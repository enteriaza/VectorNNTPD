using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;

namespace VectorNNTPD.OverviewDbService.Tests.Membership
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class ReplacementTailPublicationTests
    {
        [OverviewDbMySqlFact]
        public async Task OpenTail_CanBeSealedAndDrained()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-drain@example.com>");
            var sealedPartition = await harness.Catalogue(1).GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbPartitionState.Sealed, sealedPartition.State);
            Assert.Equal(OverviewDbDrainState.Complete, sealedPartition.DrainState);
        }

        [OverviewDbMySqlFact]
        public async Task Replacement_CannotBePublishedBeforeDrainCompletion()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<replace-early-1@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, open.Generation, 1, OverviewDbPartitionState.Sealed);
            var publisher = new OverviewDbReplacementTailPublisher(catalogue, harness.Store(1));
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => publisher.PublishAsync(group.NewsgroupId, group.PartitionId));
            Assert.Contains("drain", error.Message, StringComparison.OrdinalIgnoreCase);
            var live = await catalogue.GetNewsgroupAsync(group.NewsgroupId);
            Assert.Equal(group.PartitionId, live.TailPartitionId);
            Assert.Null(await catalogue.TryGetReplacementTailAsync(group.PartitionId));
        }

        [OverviewDbMySqlFact]
        public async Task Replacement_PublishesAfterDrain_AndOldTailRemainsSealed()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-ok@example.com>");
            var catalogue = harness.Catalogue(1);
            var oldHighWater = Assert.Single(await catalogue.GetProducerStreamsAsync(group.PartitionId)).LastAssignedSeq;
            var publisher = new OverviewDbReplacementTailPublisher(catalogue, harness.Store(1));
            var replacement = await publisher.PublishAsync(group.NewsgroupId, group.PartitionId);
            Assert.Equal(OverviewDbPartitionState.Open, replacement.State);
            Assert.NotEqual(group.PartitionId, replacement.PartitionId);
            Assert.NotNull(replacement.GrantId);
            Assert.Equal(replacement.GrantLow, replacement.NextArticleNumber);
            var previous = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbPartitionState.Sealed, previous.State);
            Assert.Equal(OverviewDbDrainState.Complete, previous.DrainState);
            var live = await catalogue.GetNewsgroupAsync(group.NewsgroupId);
            Assert.Equal(replacement.PartitionId, live.TailPartitionId);
            Assert.Equal(1, await CountOpenTailsAsync(harness.Database, group.NewsgroupId));
            Assert.Empty(await catalogue.GetProducerStreamsAsync(replacement.PartitionId));
            Assert.Equal(oldHighWater, Assert.Single(await catalogue.GetProducerStreamsAsync(group.PartitionId)).LastAssignedSeq);
            var reader = new OverviewDbPlacementReader(harness.Database);
            var discovered = await reader.GetNewsgroupByNameAsync(Encoding.ASCII.GetBytes(group.Name));
            var tail = await reader.GetPartitionAsync(discovered.TailPartitionId!.Value);
            Assert.Equal(replacement.PartitionId, tail.PartitionId);
            Assert.Equal("Open", tail.State);
        }

        [OverviewDbMySqlFact]
        public async Task BeginWithoutComplete_LeavesPreviousTailAndNoOpenReplacement()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-partial@example.com>");
            var catalogue = harness.Catalogue(1);
            var creating = await catalogue.BeginReplacementTailAsync(group.NewsgroupId, group.PartitionId, 1);
            Assert.Equal(OverviewDbPartitionState.Creating, creating.State);
            Assert.Null(creating.GrantId);
            var live = await catalogue.GetNewsgroupAsync(group.NewsgroupId);
            Assert.Equal(group.PartitionId, live.TailPartitionId);
            Assert.Equal(0, await CountOpenTailsAsync(harness.Database, group.NewsgroupId));
            var retry = await catalogue.BeginReplacementTailAsync(group.NewsgroupId, group.PartitionId, 1);
            Assert.Equal(creating.PartitionId, retry.PartitionId);
        }

        [OverviewDbMySqlFact]
        public async Task RetryAfterPublication_ReturnsSameReplacement()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-retry@example.com>");
            var publisher = new OverviewDbReplacementTailPublisher(harness.Catalogue(1), harness.Store(1));
            var first = await publisher.PublishAsync(group.NewsgroupId, group.PartitionId);
            var second = await publisher.PublishAsync(group.NewsgroupId, group.PartitionId);
            var catalogueRetry = await harness.Catalogue(1).CompleteReplacementTailAsync(group.PartitionId);
            Assert.Equal(first.PartitionId, second.PartitionId);
            Assert.Equal(first.PartitionId, catalogueRetry.PartitionId);
            Assert.Equal(first.GrantId, catalogueRetry.GrantId);
            Assert.Equal(1, await CountOpenTailsAsync(harness.Database, group.NewsgroupId));
        }

        [OverviewDbMySqlFact]
        public async Task ConcurrentReplacementAttempts_PublishOneTail()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-concurrent@example.com>");
            var left = new OverviewDbReplacementTailPublisher(harness.Catalogue(1), harness.Store(1));
            var rightCatalogue = harness.Catalogue(1);
            var right = new OverviewDbReplacementTailPublisher(rightCatalogue, harness.Store(1));
            var results = await Task.WhenAll(
                left.PublishAsync(group.NewsgroupId, group.PartitionId),
                right.PublishAsync(group.NewsgroupId, group.PartitionId));
            Assert.Equal(results[0].PartitionId, results[1].PartitionId);
            Assert.Equal(1, await CountOpenTailsAsync(harness.Database, group.NewsgroupId));
        }

        [OverviewDbMySqlFact]
        public async Task UnknownServerAndInvalidEndpoint_AreRejected()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-owner@example.com>");
            var unknown = new MySqlOverviewDbPlacementCatalogue(harness.Database, 3);
            var missing = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => unknown.BeginReplacementTailAsync(group.NewsgroupId, group.PartitionId, 3));
            Assert.Contains("not present", missing.Message, StringComparison.OrdinalIgnoreCase);

            await using (var session = await harness.Database.OpenAsync())
            {
                await using var update = session.CreateCommand();
                update.CommandText = "UPDATE overviewdb_servers SET endpoint = 'not-an-endpoint' WHERE server_id = 1";
                await update.ExecuteNonQueryAsync();
            }

            try
            {
                var invalid = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                    () => harness.Catalogue(1).BeginReplacementTailAsync(group.NewsgroupId, group.PartitionId, 1));
                Assert.Contains("endpoint", invalid.Message, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                await harness.Catalogue(1).EnsureLocalServerAsync(harness.Endpoints[1], harness.LocatorEndpoints[1]);
            }
        }

        [OverviewDbMySqlFact]
        public async Task UnavailableOwner_DoesNotPublishOpenTail()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(
                1,
                1,
                8,
                startInProcessListeners: false,
                startIndependentProcesses: true);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-down@example.com>");
            harness.StopProcess(1);
            var catalogue = harness.Catalogue(1);
            var store = await OverviewStore.OpenAsync(
                harness.ServerDirectory(1),
                new PartitionOptions
                {
                    Directory = harness.ServerDirectory(1),
                    Placement = catalogue,
                    MaxPendingRecords = 1,
                    CommitInterval = TimeSpan.Zero,
                });
            try
            {
                var publisher = new OverviewDbReplacementTailPublisher(catalogue, store);
                var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                    () => publisher.PublishAsync(group.NewsgroupId, group.PartitionId));
                Assert.Contains("not reachable", error.Message, StringComparison.OrdinalIgnoreCase);
                var live = await catalogue.GetNewsgroupAsync(group.NewsgroupId);
                Assert.Equal(group.PartitionId, live.TailPartitionId);
                var previous = await catalogue.GetPartitionAsync(group.PartitionId);
                Assert.Equal(OverviewDbPartitionState.Sealed, previous.State);
                Assert.Null(await catalogue.TryGetReplacementTailAsync(group.PartitionId));
            }
            finally
            {
                await store.DisposeAsync();
            }
        }

        [OverviewDbMySqlFact]
        public async Task OwnerCannotOpenCreatingPartition_DoesNotPublishOpenTail()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-lock@example.com>");
            var catalogue = harness.Catalogue(1);
            var creating = await catalogue.BeginReplacementTailAsync(group.NewsgroupId, group.PartitionId, 1);
            var held = await OverviewPartition.OpenAsync(new PartitionOptions
            {
                Directory = Path.Combine(harness.ServerDirectory(1), "partitions", $"{creating.PartitionId:x16}"),
                PartitionId = creating.PartitionId,
                Placement = catalogue,
                MaxPendingRecords = 1,
                CommitInterval = TimeSpan.Zero,
            });
            try
            {
                var publisher = new OverviewDbReplacementTailPublisher(catalogue, harness.Store(1));
                await Assert.ThrowsAsync<OverviewStoreException>(
                    () => publisher.PublishAsync(group.NewsgroupId, group.PartitionId));
                var live = await catalogue.GetNewsgroupAsync(group.NewsgroupId);
                Assert.Equal(group.PartitionId, live.TailPartitionId);
                var stillCreating = await catalogue.GetPartitionAsync(creating.PartitionId);
                Assert.Equal(OverviewDbPartitionState.Creating, stillCreating.State);
            }
            finally
            {
                await held.DisposeAsync();
            }
        }

        [OverviewDbMySqlFact]
        public async Task InitialGrant_IsDurableBeforeOpen_AndOldTailReceivesNoNewGrant()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-grant@example.com>");
            var catalogue = harness.Catalogue(1);
            var previous = await catalogue.GetPartitionAsync(group.PartitionId);
            var previousHigh = previous.GrantHigh;
            var replacement = await new OverviewDbReplacementTailPublisher(catalogue, harness.Store(1))
                .PublishAsync(group.NewsgroupId, group.PartitionId);
            Assert.NotNull(replacement.GrantId);
            Assert.NotNull(replacement.GrantLow);
            Assert.NotNull(replacement.GrantHigh);
            if (previousHigh is ulong high)
            {
                Assert.Equal(high + 1UL, replacement.GrantLow);
                Assert.Equal(high + 8UL, replacement.GrantHigh);
                await catalogue.PersistNextArticleNumberAsync(
                    group.PartitionId,
                    previous.Generation,
                    high + 1UL);
            }

            var sealedGrant = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.EnsureGrantAsync(group.NewsgroupId, group.PartitionId, previous.Generation));
            Assert.Contains("grant", sealedGrant.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(previous.GrantId, (await catalogue.GetPartitionAsync(group.PartitionId)).GrantId);
            var reused = await catalogue.EnsureGrantAsync(group.NewsgroupId, replacement.PartitionId, replacement.Generation);
            Assert.Equal(replacement.GrantId, reused.GrantId);
        }

        [OverviewDbMySqlFact]
        public async Task ExhaustedAllocation_DoesNotPublishReplacement()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-exhausted@example.com>");
            await using (var session = await harness.Database.OpenAsync())
            {
                await using var update = session.CreateCommand();
                update.CommandText =
                    """
                    UPDATE overviewdb_newsgroups
                    SET next_unallocated = 0,
                        allocation_exhausted = 1
                    WHERE newsgroup_id = @id
                    """;
                OverviewDbUnsigned64.Add(update, "@id", group.NewsgroupId);
                await update.ExecuteNonQueryAsync();
            }

            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => new OverviewDbReplacementTailPublisher(harness.Catalogue(1), harness.Store(1))
                    .PublishAsync(group.NewsgroupId, group.PartitionId));
            Assert.Contains("exhausted", error.Message, StringComparison.OrdinalIgnoreCase);
            var live = await harness.Catalogue(1).GetNewsgroupAsync(group.NewsgroupId);
            Assert.Equal(group.PartitionId, live.TailPartitionId);
            Assert.Null(await harness.Catalogue(1).TryGetReplacementTailAsync(group.PartitionId));
        }

        [OverviewDbMySqlFact]
        public async Task ReplacementGrant_HonoursUnsignedBoundaryAndExhaustion()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-ulong@example.com>");
            await using (var session = await harness.Database.OpenAsync())
            {
                await using var update = session.CreateCommand();
                update.CommandText =
                    """
                    UPDATE overviewdb_newsgroups
                    SET next_unallocated = @next_unallocated,
                        allocation_exhausted = 0,
                        grant_size = 16
                    WHERE newsgroup_id = @id
                    """;
                OverviewDbUnsigned64.Add(update, "@next_unallocated", ulong.MaxValue - 3UL);
                OverviewDbUnsigned64.Add(update, "@id", group.NewsgroupId);
                await update.ExecuteNonQueryAsync();
            }

            var catalogue = harness.Catalogue(1);
            var replacement = await new OverviewDbReplacementTailPublisher(catalogue, harness.Store(1))
                .PublishAsync(group.NewsgroupId, group.PartitionId);
            Assert.Equal(ulong.MaxValue - 3UL, replacement.GrantLow);
            Assert.Equal(ulong.MaxValue, replacement.GrantHigh);
            var live = await catalogue.GetNewsgroupAsync(group.NewsgroupId);
            Assert.True(live.AllocationExhausted);
            Assert.Equal(0UL, live.NextUnallocated);
            await catalogue.PersistNextArticleNumberAsync(replacement.PartitionId, replacement.Generation, 0);
            var exhausted = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.EnsureGrantAsync(group.NewsgroupId, replacement.PartitionId, replacement.Generation));
            Assert.Contains("exhausted", exhausted.Message, StringComparison.OrdinalIgnoreCase);
        }

        [OverviewDbMySqlFact]
        public async Task NewProducerStream_StartsAtOne_AndRejectsOldSequence()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-seq@example.com>");
            var catalogue = harness.Catalogue(1);
            var replacement = await new OverviewDbReplacementTailPublisher(catalogue, harness.Store(1))
                .PublishAsync(group.NewsgroupId, group.PartitionId);
            Assert.Equal(1UL, journal.GetNextPartitionSequence(replacement.PartitionId));
            var skipped = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.AssignProducerSequenceAsync(replacement.PartitionId, journal.ProducerId, 2, replacement.Generation));
            Assert.Contains("next sequence", skipped.Message, StringComparison.OrdinalIgnoreCase);
            var first = await catalogue.AssignProducerSequenceAsync(replacement.PartitionId, journal.ProducerId, 1, replacement.Generation);
            Assert.Equal(1UL, first);
        }

        [OverviewDbMySqlFact]
        public async Task ConcurrentSequenceAssignment_OnNewTail_Serializes()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-assign@example.com>");
            var catalogue = harness.Catalogue(1);
            var replacement = await new OverviewDbReplacementTailPublisher(catalogue, harness.Store(1))
                .PublishAsync(group.NewsgroupId, group.PartitionId);
            var left = catalogue.AssignProducerSequenceAsync(replacement.PartitionId, journal.ProducerId, 1, replacement.Generation);
            var right = harness.Catalogue(1).AssignProducerSequenceAsync(replacement.PartitionId, journal.ProducerId, 1, replacement.Generation);
            var assigned = await Task.WhenAll(left, right);
            Assert.All(assigned, seq => Assert.Equal(1UL, seq));
            Assert.Equal(1UL, Assert.Single(await catalogue.GetProducerStreamsAsync(replacement.PartitionId)).LastAssignedSeq);
        }

        [OverviewDbMySqlFact]
        public async Task FrozenOldTailMembership_StaysAssigned_AndNewMembershipUsesReplacement()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<replace-frozen-1@example.com>", group.Name));
            var sink = new CatalogueMembershipSink(harness.Database, harness.Client);
            NumberedMembershipCommit.AllocateJournalMemberships(journal, first.ProducerSeq);
            var publication = new OverviewMembershipPublication(journal, sink);
            Assert.True(await publication.PublishLogicalAsync(first.ProducerSeq));
            var frozen = Assert.Single(journal.GetMemberships(first.ProducerSeq));
            Assert.Equal(group.PartitionId, frozen.PartitionId);
            await DrainTailAsync(harness, journal, group, "<replace-frozen-drain@example.com>", alreadyPublished: true);
            var replacement = await new OverviewDbReplacementTailPublisher(harness.Catalogue(1), harness.Store(1))
                .PublishAsync(group.NewsgroupId, group.PartitionId);

            var retry = await sink.PublishFrozenAsync(new OverviewMembershipPublishRequest
            {
                Article = OverviewArticleV1Codec.Decode(first.Payload),
                Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                ProducerId = journal.ProducerId,
                ProducerSeq = frozen.ProducerSeq,
                PartitionId = frozen.PartitionId,
                ServerId = frozen.ServerId,
                Generation = frozen.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(first.Payload)).MessageId)),
            });
            Assert.Equal(OverviewMembershipPublishStatus.AlreadyPresent, retry.Status);
            var lookup = await harness.LookupAsync(group, "<replace-frozen-1@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);

            var next = journal.Append(MembershipLiveHarness.CreateRecord("<replace-frozen-2@example.com>", group.Name));
            NumberedMembershipCommit.AllocateJournalMemberships(journal, next.ProducerSeq);
            Assert.True(await publication.PublishLogicalAsync(next.ProducerSeq));
            var fresh = Assert.Single(journal.GetMemberships(next.ProducerSeq));
            Assert.Equal(replacement.PartitionId, fresh.PartitionId);
            Assert.Equal(1UL, fresh.ProducerSeq);
            Assert.NotEqual(frozen.PartitionId, fresh.PartitionId);
            var previous = await harness.Catalogue(1).GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbPartitionState.Sealed, previous.State);
        }

        [OverviewDbMySqlFact]
        public async Task IndependentProcess_PublishesReplacement_AndHostRecoversIt()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(
                1,
                1,
                8,
                startInProcessListeners: false,
                startIndependentProcesses: true);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-process-1@example.com>");
            var replacementId = await PublishReplacementProcessAsync(harness, group);
            var catalogue = harness.Catalogue(1);
            var replacement = await catalogue.GetPartitionAsync(replacementId);
            Assert.Equal(OverviewDbPartitionState.Open, replacement.State);
            var live = await catalogue.GetNewsgroupAsync(group.NewsgroupId);
            Assert.Equal(replacementId, live.TailPartitionId);

            var next = journal.Append(MembershipLiveHarness.CreateRecord("<replace-process-2@example.com>", group.Name));
            var assigned = await catalogue.AssignProducerSequenceAsync(replacementId, journal.ProducerId, 1, replacement.Generation);
            var published = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(next.Payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = assigned,
                    PartitionId = replacementId,
                    ServerId = 1,
                    Generation = replacement.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(next.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, published.Status);
            var lookupOld = await harness.LookupAsync(group, "<replace-process-1@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookupOld.Status);

            harness.StopProcess(1);
            await harness.RestartProcessAsync(1);
            var recovered = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbPartitionState.Sealed, recovered.State);
            Assert.Equal(OverviewDbDrainState.Complete, recovered.DrainState);
            var recoveredTail = await catalogue.GetPartitionAsync(replacementId);
            Assert.Equal(OverviewDbPartitionState.Open, recoveredTail.State);
            var lookupNew = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodeLookup(
                    Encoding.ASCII.GetBytes(group.Name),
                    Encoding.ASCII.GetBytes("<replace-process-2@example.com>"),
                    replacementId,
                    1,
                    recoveredTail.Generation));
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookupNew.Status);
        }

        [OverviewDbMySqlFact]
        public async Task ConcurrentGrantRequests_AfterReplacement_ReuseInitialGrant()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            await DrainTailAsync(harness, journal, group, "<replace-grant-race@example.com>");
            var catalogue = harness.Catalogue(1);
            var replacement = await new OverviewDbReplacementTailPublisher(catalogue, harness.Store(1))
                .PublishAsync(group.NewsgroupId, group.PartitionId);
            var grants = await Task.WhenAll(
                catalogue.EnsureGrantAsync(group.NewsgroupId, replacement.PartitionId, replacement.Generation),
                harness.Catalogue(1).EnsureGrantAsync(group.NewsgroupId, replacement.PartitionId, replacement.Generation));
            Assert.Equal(grants[0].GrantId, grants[1].GrantId);
            Assert.Equal(replacement.GrantLow, grants[0].GrantLow);
            Assert.Equal(replacement.GrantHigh, grants[0].GrantHigh);
        }

        private static async Task DrainTailAsync(
            MembershipLiveHarness harness,
            OverviewPublisherJournal journal,
            MembershipLiveHarness.LiveGroup group,
            string messageId,
            bool alreadyPublished = false)
        {
            if (!alreadyPublished)
            {
                var first = journal.Append(MembershipLiveHarness.CreateRecord(messageId, group.Name));
                Assert.Equal(
                    (byte)OverviewMembershipPublishStatus.Durable,
                    (await harness.PublishAsync(group, journal, first.ProducerSeq, first.ProducerSeq)).Status);
            }

            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            var streams = await catalogue.GetProducerStreamsAsync(group.PartitionId);
            var nextSeq = streams.Length == 0 ? 1UL : streams[0].LastAssignedSeq + 1UL;
            if (open.State == OverviewDbPartitionState.Open)
            {
                await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, nextSeq, open.Generation);
                var before = await catalogue.GetPartitionAsync(group.PartitionId);
                await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
                var drained = journal.Append(
                    MembershipLiveHarness.CreateRecord(messageId.TrimEnd('>') + ".drain>", group.Name));
                var sealedPartition = await catalogue.GetPartitionAsync(group.PartitionId);
                var response = await harness.Client.CallAsync(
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
                Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, response.Status);
                Assert.Equal(OverviewDbDrainState.Complete, (await catalogue.GetPartitionAsync(group.PartitionId)).DrainState);
                _ = sealedPartition;
            }
        }

        private static async Task<int> CountOpenTailsAsync(NntpDbService database, ulong newsgroupId)
        {
            await using var session = await database.OpenAsync();
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                SELECT COUNT(*)
                FROM overviewdb_partitions
                WHERE newsgroup_id = @id
                  AND state = 'Open'
                """;
            OverviewDbUnsigned64.Add(command, "@id", newsgroupId);
            var value = await command.ExecuteScalarAsync();
            return Convert.ToInt32(value, CultureInfo.InvariantCulture);
        }

        private static async Task<ulong> PublishReplacementProcessAsync(
            MembershipLiveHarness harness,
            MembershipLiveHarness.LiveGroup group)
        {
            var resultPath = Path.Combine(harness.Root, "replacement-result.txt");
            var manifestPath = Path.Combine(harness.Root, "replacement.json");
            await File.WriteAllTextAsync(
                manifestPath,
                JsonSerializer.Serialize(new
                {
                    ServerId = 1,
                    DataDirectory = harness.ServerDirectory(1),
                    NewsgroupId = group.NewsgroupId,
                    PreviousPartitionId = group.PartitionId,
                    ResultPath = resultPath,
                }));
            var host = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.dll");
            using var process = Process.Start(new ProcessStartInfo
            {
                FileName = "dotnet",
                ArgumentList = { host, "--publish-replacement-tail", manifestPath },
                UseShellExecute = false,
                RedirectStandardError = true,
            })!;
            var stderr = await process.StandardError.ReadToEndAsync();
            await process.WaitForExitAsync();
            Assert.True(process.ExitCode == 0, stderr);
            return ulong.Parse(await File.ReadAllTextAsync(resultPath), CultureInfo.InvariantCulture);
        }
    }
}

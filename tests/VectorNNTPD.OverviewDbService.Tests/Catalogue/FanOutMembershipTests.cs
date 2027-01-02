using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Tests.Catalogue
{
    public sealed class FanOutMembershipTests
    {
        [Fact]
        public async Task SingleGroupArticle_PublishesOneMembership()
        {
            await using var support = await FanOutTestSupport.CreateAsync((11, "alt.one", 21, 1, 16));
            var result = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<one@example.com>", "alt.one"),
                7,
                TestContext.Current.CancellationToken);

            Assert.True(result.AllMembershipsDurable);
            Assert.Single(result.Memberships);
            Assert.Equal(OverviewMembershipState.Durable, result.Memberships[0].State);
            Assert.Equal(FanOutTestSupport.Number("<one@example.com>", "alt.one"), result.Memberships[0].ArticleNumber);
            Assert.Equal(1UL, result.Memberships[0].ProducerSeq);
            Assert.Equal(21UL, result.Memberships[0].PartitionId);
        }

        [Fact]
        public async Task CrossPost_PublishesIndependentMembershipsOnDifferentPartitions()
        {
            await using var support = await FanOutTestSupport.CreateAsync(
                (11, "alt.one", 21, 1, 16),
                (12, "alt.two", 22, 1, 16));
            var first = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<seed@example.com>", "alt.one"),
                7,
                TestContext.Current.CancellationToken);
            Assert.Equal(FanOutTestSupport.Number("<seed@example.com>", "alt.one"), first.Memberships[0].ArticleNumber);

            var result = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<cross@example.com>", "alt.two", "alt.one"),
                7,
                TestContext.Current.CancellationToken);

            Assert.True(result.AllMembershipsDurable);
            Assert.Equal(2, result.Memberships.Length);
            Assert.Equal("alt.one"u8.ToArray(), result.Memberships[0].Newsgroup);
            Assert.Equal("alt.two"u8.ToArray(), result.Memberships[1].Newsgroup);
            Assert.Equal(FanOutTestSupport.Number("<cross@example.com>", "alt.one"), result.Memberships[0].ArticleNumber);
            Assert.Equal(FanOutTestSupport.Number("<cross@example.com>", "alt.two"), result.Memberships[1].ArticleNumber);
            Assert.Equal(21UL, result.Memberships[0].PartitionId);
            Assert.Equal(22UL, result.Memberships[1].PartitionId);
            Assert.Equal(2UL, result.Memberships[0].ProducerSeq);
            Assert.Equal(1UL, result.Memberships[1].ProducerSeq);

            var one = (await support.Stores[1].GetPartitionAsync(21)).TryGetByMessageId("alt.one"u8, "<cross@example.com>"u8);
            var two = (await support.Stores[1].GetPartitionAsync(22)).TryGetByMessageId("alt.two"u8, "<cross@example.com>"u8);
            Assert.NotNull(one);
            Assert.NotNull(two);
            Assert.Equal(one.Record.MessageId, two.Record.MessageId);
            Assert.Equal("subject"u8.ToArray(), one.Record.Subject);
            Assert.Equal("subject"u8.ToArray(), two.Record.Subject);
            Assert.Equal(1798027200, one.Record.CanonicalUtc);
            Assert.Equal(1798027200, two.Record.CanonicalUtc);
            Assert.Equal(2, (await support.Stores[1].GetPartitionAsync(21)).RecordCount);
            Assert.Equal(1, (await support.Stores[1].GetPartitionAsync(22)).RecordCount);
        }

        [Fact]
        public async Task CrossPost_PublishesIndependentMembershipsOnDifferentServers()
        {
            await using var support = await FanOutTestSupport.CreateAsync(
                (11, "alt.one", 21, 1, 16),
                (12, "alt.two", 22, 2, 16));
            var result = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<servers@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);

            Assert.True(result.AllMembershipsDurable);
            Assert.Equal(1, result.Memberships[0].ServerId);
            Assert.Equal(2, result.Memberships[1].ServerId);
            Assert.Equal(FanOutTestSupport.Number("<servers@example.com>", "alt.one"), result.Memberships[0].ArticleNumber);
            Assert.Equal(FanOutTestSupport.Number("<servers@example.com>", "alt.two"), result.Memberships[1].ArticleNumber);
            Assert.NotNull((await support.Stores[1].GetPartitionAsync(21)).TryGetByMessageId("alt.one"u8, "<servers@example.com>"u8));
            Assert.NotNull((await support.Stores[2].GetPartitionAsync(22)).TryGetByMessageId("alt.two"u8, "<servers@example.com>"u8));
        }

        [Fact]
        public async Task DuplicateDelivery_KeepsAssignedArticleNumbers()
        {
            await using var support = await FanOutTestSupport.CreateAsync(
                (11, "alt.one", 21, 1, 16),
                (12, "alt.two", 22, 1, 16));
            var first = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<dup@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);
            var second = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<dup@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);

            Assert.True(second.AllMembershipsDurable);
            Assert.Equal(OverviewMembershipState.AlreadyPresent, second.Memberships[0].State);
            Assert.Equal(OverviewMembershipState.AlreadyPresent, second.Memberships[1].State);
            Assert.Equal(first.Memberships[0].ArticleNumber, second.Memberships[0].ArticleNumber);
            Assert.Equal(first.Memberships[1].ArticleNumber, second.Memberships[1].ArticleNumber);
        }

        [Fact]
        public async Task DuplicateGroupNames_AreCollapsedDeterministically()
        {
            await using var support = await FanOutTestSupport.CreateAsync((11, "alt.one", 21, 1, 16));
            var result = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<names@example.com>", "ALT.ONE", "alt.one"),
                7,
                TestContext.Current.CancellationToken);

            Assert.True(result.AllMembershipsDurable);
            Assert.Single(result.Memberships);
            Assert.Equal("alt.one"u8.ToArray(), result.Memberships[0].Newsgroup);
        }

        [Fact]
        public async Task RetryAfterOneMembership_KeepsTheCommittedIdentity()
        {
            await using var support = await FanOutTestSupport.CreateAsync(
                (11, "alt.one", 21, 1, 16),
                (12, "alt.two", 22, 1, 16));
            support.FanOut.AfterMembership = async (membership, _) =>
            {
                if (membership.PartitionId == 21 && membership.State == OverviewMembershipState.Durable)
                {
                    await support.Catalogue.TransitionOwnershipAsync(22, 1, 1, OverviewDbPartitionState.Sealed);
                }
            };

            var partial = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<partial@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);
            Assert.False(partial.AllMembershipsDurable);
            Assert.Equal(OverviewMembershipState.Durable, partial.Memberships[0].State);
            Assert.Equal(OverviewMembershipState.Failed, partial.Memberships[1].State);
            var assigned = partial.Memberships[0].ArticleNumber;

            support.FanOut.AfterMembership = null;
            var retry = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<partial@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);

            Assert.False(retry.AllMembershipsDurable);
            Assert.Equal(OverviewMembershipState.AlreadyPresent, retry.Memberships[0].State);
            Assert.Equal(assigned, retry.Memberships[0].ArticleNumber);
            Assert.Equal(OverviewMembershipState.Failed, retry.Memberships[1].State);
        }

        [Fact]
        public async Task PartialMembershipAlreadyPresent_PublishesOnlyTheMissingGroup()
        {
            await using var support = await FanOutTestSupport.CreateAsync(
                (11, "alt.one", 21, 1, 16),
                (12, "alt.two", 22, 1, 16));
            var first = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<present@example.com>", "alt.one"),
                7,
                TestContext.Current.CancellationToken);
            var result = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<present@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);

            Assert.True(result.AllMembershipsDurable);
            Assert.Equal(OverviewMembershipState.AlreadyPresent, result.Memberships[0].State);
            Assert.Equal(first.Memberships[0].ArticleNumber, result.Memberships[0].ArticleNumber);
            Assert.Equal(OverviewMembershipState.Durable, result.Memberships[1].State);
        }

        [Fact]
        public async Task MessageIdConflict_KeepsTheOriginalMembership()
        {
            await using var support = await FanOutTestSupport.CreateAsync((11, "alt.one", 21, 1, 16));
            var first = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<conflict@example.com>", "alt.one"),
                7,
                TestContext.Current.CancellationToken);
            var conflict = FanOutTestSupport.Article("<conflict@example.com>", "alt.one");
            conflict = new OverviewLogicalArticle
            {
                MessageId = conflict.MessageId,
                Newsgroups = conflict.Newsgroups,
                Subject = "other"u8.ToArray(),
                From = conflict.From,
                References = conflict.References,
                CanonicalUtc = conflict.CanonicalUtc,
                Bytes = conflict.Bytes,
                Lines = conflict.Lines,
                ArticleNumbers = conflict.ArticleNumbers,
            };
            var second = await support.FanOut.PublishAsync(conflict, 7, TestContext.Current.CancellationToken);
            var hit = (await support.Stores[1].GetPartitionAsync(21)).TryGetByMessageId("alt.one"u8, "<conflict@example.com>"u8);

            Assert.Equal(OverviewMembershipState.AlreadyPresent, second.Memberships[0].State);
            Assert.Equal(first.Memberships[0].ArticleNumber, second.Memberships[0].ArticleNumber);
            Assert.Equal("subject"u8.ToArray(), hit!.Record.Subject);
        }

        [Fact]
        public async Task CatalogueUnavailable_FailsClosedWithoutAcknowledgement()
        {
            await using var support = await FanOutTestSupport.CreateAsync(
                (11, "alt.one", 21, 1, 16),
                (12, "alt.two", 22, 1, 16));
            support.Catalogue.Unavailable = true;
            var result = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<down@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);

            Assert.False(result.AllMembershipsDurable);
            Assert.All(result.Memberships, membership => Assert.Equal(OverviewMembershipState.Failed, membership.State));
        }

        [Fact]
        public async Task ExhaustedGrant_DoesNotBlockNumberedMembership()
        {
            await using var support = await FanOutTestSupport.CreateAsync(
                (11, "alt.one", 21, 1, 16),
                (12, "alt.two", 22, 1, 16));
            support.Catalogue.MarkAllocationExhausted(12);
            var result = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<grant@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);

            Assert.True(result.AllMembershipsDurable);
            Assert.Equal(OverviewMembershipState.Durable, result.Memberships[0].State);
            Assert.Equal(OverviewMembershipState.Durable, result.Memberships[1].State);
            Assert.Equal(FanOutTestSupport.Number("<grant@example.com>", "alt.one"), result.Memberships[0].ArticleNumber);
            Assert.Equal(FanOutTestSupport.Number("<grant@example.com>", "alt.two"), result.Memberships[1].ArticleNumber);
        }

        [Fact]
        public async Task TargetServerUnreachable_DoesNotReassignTheLocalMembership()
        {
            await using var support = await FanOutTestSupport.CreateAsync(
                (11, "alt.one", 21, 1, 16),
                (12, "alt.two", 22, 2, 16));
            await support.Stores[2].DisposeAsync();
            support.Stores.Remove(2);
            var fanOut = new OverviewMembershipFanOut(support.Catalogue, new Dictionary<int, OverviewStore> { [1] = support.Stores[1] });
            var result = await fanOut.PublishAsync(
                FanOutTestSupport.Article("<remote@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);

            Assert.False(result.AllMembershipsDurable);
            Assert.Equal(OverviewMembershipState.Durable, result.Memberships[0].State);
            Assert.Equal(OverviewMembershipState.Failed, result.Memberships[1].State);
            Assert.Contains("unreachable", result.Memberships[1].FailureReason, StringComparison.OrdinalIgnoreCase);

            var retryStores = new Dictionary<int, OverviewStore>
            {
                [1] = support.Stores[1],
                [2] = await OverviewStore.OpenAsync(
                    Path.Combine(support.Root, "server-2"),
                    new PartitionOptions
                    {
                        Directory = support.Root,
                        Placement = support.Catalogue.ForServer(2),
                        MaxPendingRecords = 1,
                        CommitInterval = TimeSpan.Zero,
                    }),
            };
            support.Stores[2] = retryStores[2];
            var retry = await new OverviewMembershipFanOut(support.Catalogue, retryStores).PublishAsync(
                FanOutTestSupport.Article("<remote@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);
            Assert.True(retry.AllMembershipsDurable);
            Assert.Equal(result.Memberships[0].ArticleNumber, retry.Memberships[0].ArticleNumber);
        }

        [Fact]
        public async Task StaleGeneration_RejectsTheAffectedMembership()
        {
            await using var support = await FanOutTestSupport.CreateAsync(
                (11, "alt.one", 21, 1, 16),
                (12, "alt.two", 22, 1, 16));
            await support.Stores[1].GetPartitionAsync(22);
            await support.Catalogue.TransitionOwnershipAsync(22, 1, 1, OverviewDbPartitionState.Open);
            var result = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<stale@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);

            Assert.False(result.AllMembershipsDurable);
            Assert.Equal(OverviewMembershipState.Durable, result.Memberships[0].State);
            Assert.Equal(OverviewMembershipState.Failed, result.Memberships[1].State);
            Assert.Contains("generation", result.Memberships[1].FailureReason, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task RestartAfterPartialPublication_RetriesWithoutReassignment()
        {
            await using var support = await FanOutTestSupport.CreateAsync(
                (11, "alt.one", 21, 1, 16),
                (12, "alt.two", 22, 1, 16));
            support.FanOut.AfterMembership = async (membership, _) =>
            {
                if (membership.PartitionId == 21)
                {
                    support.Catalogue.Unavailable = true;
                }

                await Task.CompletedTask;
            };
            var partial = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<restart@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);
            Assert.Equal(OverviewMembershipState.Durable, partial.Memberships[0].State);
            Assert.Equal(OverviewMembershipState.Failed, partial.Memberships[1].State);

            support.Catalogue.Unavailable = false;
            await support.ReopenAllAsync();
            var retry = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<restart@example.com>", "alt.one", "alt.two"),
                7,
                TestContext.Current.CancellationToken);
            Assert.True(retry.AllMembershipsDurable);
            Assert.Equal(partial.Memberships[0].ArticleNumber, retry.Memberships[0].ArticleNumber);
            Assert.Equal(OverviewMembershipState.AlreadyPresent, retry.Memberships[0].State);
        }

        [Fact]
        public async Task FailureAfterDurableAppend_RetryObservesTheCommittedMembership()
        {
            await using var support = await FanOutTestSupport.CreateAsync((11, "alt.one", 21, 1, 16));
            support.FanOut.AfterMembership = (_, _) => throw new IOException("Lost acknowledgement.");
            await Assert.ThrowsAsync<IOException>(
                () => support.FanOut.PublishAsync(
                    FanOutTestSupport.Article("<ack@example.com>", "alt.one"),
                    7,
                    TestContext.Current.CancellationToken));

            support.FanOut.AfterMembership = null;
            var retry = await support.FanOut.PublishAsync(
                FanOutTestSupport.Article("<ack@example.com>", "alt.one"),
                7,
                TestContext.Current.CancellationToken);
            Assert.True(retry.AllMembershipsDurable);
            Assert.Equal(OverviewMembershipState.AlreadyPresent, retry.Memberships[0].State);
            Assert.Equal(FanOutTestSupport.Number("<ack@example.com>", "alt.one"), retry.Memberships[0].ArticleNumber);
        }

        [Fact]
        public async Task HostedPartition_RejectsAForeignNewsgroupMembership()
        {
            await using var support = await FanOutTestSupport.CreateAsync((11, "alt.one", 21, 1, 16));
            var partition = await support.Stores[1].GetPartitionAsync(21);
            var error = await Assert.ThrowsAsync<OverviewStoreException>(
                () => partition.IngestAsync(
                    PartitionTestSupport.Batch(1, 1, ("<foreign@example.com>", "alt.other", 10)),
                    TestContext.Current.CancellationToken));
            Assert.Contains("catalogue newsgroup", error.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task UnplacedPartition_StillExpandsMultipleNewsgroups()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            await partition.IngestAsync(
                new IngestionBatch
                {
                    ProducerId = 1,
                    FirstProducerSeq = 1,
                    Records =
                    [
                        new IngestionRecord
                        {
                            SourceKind = SourceKind.Live,
                            DateMode = DateMode.Canonical,
                            CanonicalUtc = 10,
                            Bytes = 100,
                            Lines = 1,
                            ProducerSeq = 1,
                            MessageId = "<multi@example.com>"u8.ToArray(),
                            Subject = "subject"u8.ToArray(),
                            From = "a@b.c"u8.ToArray(),
                            References = [],
                            DateRaw = [],
                            Newsgroups = ["alt.one"u8.ToArray(), "alt.two"u8.ToArray()],
                            ArticleNumber = 1,
                        },
                    ],
                },
                TestContext.Current.CancellationToken);
            Assert.Equal(2, partition.RecordCount);
        }
    }
}

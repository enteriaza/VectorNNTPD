using System.Text;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Tests.Catalogue
{
    public sealed class PublisherJournalFanOutTests
    {
        private const string LocalFqdn = "nntpd01.usenet.ninja";

        [Fact]
        public async Task FrozenPublish_ReconcilesLostResponseWithoutNewArticleNumber()
        {
            await using var support = await FanOutTestSupport.CreateAsync((11, "alt.one", 21, 1, 16));
            var journalDir = Path.Combine(support.Root, "journal");
            using var journal = OverviewPublisherJournal.Open(journalDir);
            var entry = journal.Append(CreateRecord("<d4-lost@example.com>", "alt.one"));
            var group = journal.GetMemberships(entry.ProducerSeq)[0].Newsgroup;
            var target = await support.FanOut.ResolveTargetAsync(group, TestContext.Current.CancellationToken);
            journal.RecordMembershipResolved(
                entry.ProducerSeq,
                group,
                target.NewsgroupId,
                target.PartitionId,
                target.ServerId,
                target.Generation);
            journal.AssignMembershipSequence(entry.ProducerSeq, group);
            var frozen = journal.GetMembership(entry.ProducerSeq, group)!;
            var sink = new OverviewDbLocalMembershipSink(support.FanOut);
            var publication = new OverviewMembershipPublication(journal, sink);

            var first = await support.FanOut.PublishFrozenAsync(
                FanOutTestSupport.Article("<d4-lost@example.com>", "alt.one"),
                group,
                journal.ProducerId,
                frozen.ProducerSeq,
                frozen.PartitionId,
                frozen.Generation,
                TestContext.Current.CancellationToken);
            Assert.Equal(OverviewMembershipState.Durable, first.State);
            journal.RecordMembershipAllocated(entry.ProducerSeq, group, first.ArticleNumber);

            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq, TestContext.Current.CancellationToken));
            var membership = Assert.Single(journal.GetMemberships(entry.ProducerSeq));
            Assert.Equal(first.ArticleNumber, membership.ArticleNumber);
            Assert.Equal(frozen.ProducerSeq, membership.ProducerSeq);
            Assert.Equal(1, (await support.Stores[1].GetPartitionAsync(21)).RecordCount);
        }

        [Fact]
        public async Task FrozenPublish_StaleGeneration_PreservesAssignment()
        {
            await using var support = await FanOutTestSupport.CreateAsync((11, "alt.one", 21, 1, 16));
            var journalDir = Path.Combine(support.Root, "journal");
            using var journal = OverviewPublisherJournal.Open(journalDir);
            var entry = journal.Append(CreateRecord("<d4-stale@example.com>", "alt.one"));
            var group = journal.GetMemberships(entry.ProducerSeq)[0].Newsgroup;
            journal.RecordMembershipResolved(entry.ProducerSeq, group, 11, 21, 1, 1);
            journal.AssignMembershipSequence(entry.ProducerSeq, group);
            await support.Stores[1].GetPartitionAsync(21);
            await support.Catalogue.TransitionOwnershipAsync(21, 1, 1, OverviewDbPartitionState.Open);

            journal.RecordMembershipAllocated(entry.ProducerSeq, group, FanOutTestSupport.Number("<d4-stale@example.com>", "alt.one"));
            var publication = new OverviewMembershipPublication(journal, new OverviewDbLocalMembershipSink(support.FanOut));
            Assert.False(await publication.PublishLogicalAsync(entry.ProducerSeq, TestContext.Current.CancellationToken));
            var membership = journal.GetMembership(entry.ProducerSeq, group)!;
            Assert.Equal(21UL, membership.PartitionId);
            Assert.Equal(1UL, membership.Generation);
            Assert.Equal(1UL, membership.ProducerSeq);
            Assert.Equal(OverviewJournalMembershipState.FailedRetryable, membership.State);
        }

        [Fact]
        public async Task MultiGroup_PartialCommit_RetryKeepsOriginalNumbers()
        {
            await using var support = await FanOutTestSupport.CreateAsync(
                (11, "alt.one", 21, 1, 16),
                (12, "alt.two", 22, 1, 16));
            var journalDir = Path.Combine(support.Root, "journal");
            ulong logicalSeq;
            OverviewJournalMembership committed;
            using (var journal = OverviewPublisherJournal.Open(journalDir))
            {
                var entry = journal.Append(CreateRecord("<d4-partial@example.com>", "alt.two,alt.one"));
                logicalSeq = entry.ProducerSeq;
                var sink = new OverviewDbLocalMembershipSink(support.FanOut);
                var publication = new OverviewMembershipPublication(journal, sink);
                var memberships = journal.GetMemberships(entry.ProducerSeq);
                journal.RecordMembershipAllocated(
                    entry.ProducerSeq,
                    memberships.Single(item => item.Newsgroup.AsSpan().SequenceEqual("alt.one"u8)).Newsgroup,
                    FanOutTestSupport.Number("<d4-partial@example.com>", "alt.one"));

                Assert.False(await publication.PublishLogicalAsync(entry.ProducerSeq, TestContext.Current.CancellationToken));
                var partial = journal.GetMemberships(entry.ProducerSeq);
                Assert.Contains(partial, membership => membership.IsComplete);
                committed = partial.First(membership => membership.IsComplete);
            }

            using var restarted = OverviewPublisherJournal.Open(journalDir);
            Assert.Single(restarted.GetPending());
            var recovered = restarted.GetMembership(logicalSeq, committed.Newsgroup)!;
            Assert.Equal(committed.ArticleNumber, recovered.ArticleNumber);
            Assert.Equal(committed.ProducerSeq, recovered.ProducerSeq);
            Assert.Equal(committed.PartitionId, recovered.PartitionId);
        }

        private static ArticleRecord CreateRecord(string messageId, string newsgroups)
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: " + messageId + "\r\n" +
                "Newsgroups: " + newsgroups + "\r\n" +
                "From: user@example.test\r\n" +
                "Subject: journal-test\r\n" +
                "\r\n" +
                "body\r\n";
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser(LocalFqdn),
                Encoding.ASCII.GetBytes(destuffed));
            Assert.True(created.IsAccepted);
            return created.Record;
        }
    }
}

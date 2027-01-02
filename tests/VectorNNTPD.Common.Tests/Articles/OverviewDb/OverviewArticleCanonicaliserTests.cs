using System.Text;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Articles.Parsing;

namespace VectorNNTPD.Common.Tests.Articles.OverviewDb
{
    /// <summary>Deterministic OverviewDB metadata canonicalisation rules.</summary>
    public sealed class OverviewArticleCanonicaliserTests
    {
        /// <summary>Local hop used when parsing articles before canonicalisation.</summary>
        private const string LocalFqdn = "nntpd01.usenet.ninja";

        /// <summary>Message-ID case is preserved; the value is not rewritten.</summary>
        [Fact]
        public void Canonicalise_PreservesMessageIdCase()
        {
            var record = CreateRecord("<Keep.Case@Example.TEST>");
            var canonical = OverviewArticleCanonicaliser.Canonicalise(record);
            Assert.Equal("<Keep.Case@Example.TEST>", Encoding.ASCII.GetString(canonical.MessageId));
        }

        /// <summary>Newsgroup names are ASCII-lowercased and keep header order.</summary>
        [Fact]
        public void Canonicalise_LowercasesNewsgroups_AndPreservesOrder()
        {
            var record = CreateRecord("<groups@example.test>", newsgroups: "ALT.test, Rec.TEST");
            var canonical = OverviewArticleCanonicaliser.Canonicalise(record);
            Assert.Equal(2, canonical.Newsgroups.Length);
            Assert.Equal("alt.test", Encoding.ASCII.GetString(canonical.Newsgroups[0]));
            Assert.Equal("rec.test", Encoding.ASCII.GetString(canonical.Newsgroups[1]));
        }

        /// <summary>A newsgroup name with an empty dotted component is rejected.</summary>
        [Fact]
        public void Canonicalise_RejectsEmptyNewsgroupComponent()
        {
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser(LocalFqdn),
                Encoding.ASCII.GetBytes(
                    "Path: peer.example\r\n" +
                    "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                    "Message-ID: <empty-component@example.test>\r\n" +
                    "Newsgroups: alt..test\r\n" +
                    "From: user@example.test\r\n" +
                    "Subject: canonical-test\r\n" +
                    "\r\n" +
                    "body\r\n"));
            if (!created.IsAccepted)
            {
                Assert.Equal(NntpArticleParseFailureCode.InvalidNewsgroups, created.ParseFailure);
                return;
            }

            Assert.Throws<OverviewCanonicalisationException>(() => OverviewArticleCanonicaliser.Canonicalise(created.Record));
        }

        /// <summary>Duplicate newsgroup names after lowercasing are rejected.</summary>
        [Fact]
        public void Canonicalise_RejectsDuplicateNewsgroups()
        {
            var record = CreateRecord("<dup-group@example.test>", newsgroups: "alt.test,ALT.TEST");
            Assert.Throws<OverviewCanonicalisationException>(() => OverviewArticleCanonicaliser.Canonicalise(record));
        }

        /// <summary>A folded Subject is unfolded to a single space.</summary>
        [Fact]
        public void Canonicalise_UnfoldsFoldedSubject()
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: <folded-subject@example.test>\r\n" +
                "Newsgroups: alt.test\r\n" +
                "From: user@example.test\r\n" +
                "Subject: folded\r\n subject\r\n" +
                "\r\n" +
                "body\r\n";
            var canonical = OverviewArticleCanonicaliser.Canonicalise(CreateRecordFromText(destuffed));
            Assert.Equal("folded subject", Encoding.ASCII.GetString(canonical.Subject));
        }

        /// <summary>Remaining HTAB in Subject becomes SP.</summary>
        [Fact]
        public void Canonicalise_ReplacesSubjectHtabWithSpace()
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: <htab-subject@example.test>\r\n" +
                "Newsgroups: alt.test\r\n" +
                "From: user@example.test\r\n" +
                "Subject: left\tright\r\n" +
                "\r\n" +
                "body\r\n";
            var canonical = OverviewArticleCanonicaliser.Canonicalise(CreateRecordFromText(destuffed));
            Assert.Equal("left right", Encoding.ASCII.GetString(canonical.Subject));
            Assert.DoesNotContain((byte)'\t', canonical.Subject);
        }

        /// <summary>A folded Newsgroups header yields each canonical group.</summary>
        [Fact]
        public void Canonicalise_UnfoldsFoldedNewsgroups()
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: <folded-ng@example.test>\r\n" +
                "Newsgroups: group.one,\r\n group.two\r\n" +
                "From: user@example.test\r\n" +
                "Subject: folded-newsgroups\r\n" +
                "\r\n" +
                "body\r\n";
            var canonical = OverviewArticleCanonicaliser.Canonicalise(CreateRecordFromText(destuffed));
            Assert.Equal("group.one", Encoding.ASCII.GetString(canonical.Newsgroups[0]));
            Assert.Equal("group.two", Encoding.ASCII.GetString(canonical.Newsgroups[1]));
        }

        /// <summary>
        /// A folded Message-ID is not silently rewritten. Unfolding inserts a space, which
        /// is rejected rather than removed.
        /// </summary>
        [Fact]
        public void Canonicalise_FoldedMessageId_IsRejectedRatherThanRewritten()
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: <Folded.\r\n Id@Example.TEST>\r\n" +
                "Newsgroups: alt.test\r\n" +
                "From: user@example.test\r\n" +
                "Subject: folded-mid\r\n" +
                "\r\n" +
                "body\r\n";
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser(LocalFqdn),
                Encoding.ASCII.GetBytes(destuffed));
            if (!created.IsAccepted)
            {
                Assert.False(created.IsAccepted);
                return;
            }

            Assert.Throws<OverviewCanonicalisationException>(
                () => OverviewArticleCanonicaliser.Canonicalise(created.Record));
        }

        /// <summary>Canonical Date remains the 31-byte UTC form already stored on the record.</summary>
        [Fact]
        public void Canonicalise_RequiresCanonicalUtcDate()
        {
            var record = CreateRecord("<date@example.test>");
            var canonical = OverviewArticleCanonicaliser.Canonicalise(record);
            Assert.Equal("Fri, 23 Aug 2024 07:30:10 +0000", Encoding.ASCII.GetString(canonical.Date));
            Assert.True(record.Date.SequenceEqual(canonical.Date));
            Assert.Equal(31, canonical.Date.Length);
        }

        private static ArticleRecord CreateRecord(string messageId, string newsgroups = "alt.test")
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: " + messageId + "\r\n" +
                "Newsgroups: " + newsgroups + "\r\n" +
                "From: user@example.test\r\n" +
                "Subject: canonical-test\r\n" +
                "\r\n" +
                "body\r\n";
            return CreateRecordFromText(destuffed);
        }

        private static ArticleRecord CreateRecordFromText(string destuffed)
        {
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser(LocalFqdn),
                Encoding.ASCII.GetBytes(destuffed));
            Assert.True(created.IsAccepted);
            return created.Record;
        }
    }
}

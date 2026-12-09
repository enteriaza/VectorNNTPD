using System.Text;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;

namespace VectorNNTPD.BackFillerService.Tests.Retention
{
    /// <summary>
    /// M9: articles that fail CanonicalV1 admission never enter <see cref="ArticleRetentionAuthority"/>.
    /// </summary>
    public sealed class CanonicalV1AdmissionRetentionTests
    {
        /// <summary>Fixed clock anchor for ManualTimeProvider.</summary>
        private static readonly DateTimeOffset Start = new(2026, 12, 9, 12, 0, 0, TimeSpan.Zero);

        /// <summary>Missing Subject fails factory admission and cannot be retained or claimed.</summary>
        [Fact]
        public async Task Rejected_canonical_article_never_enters_retention()
        {
            var parser = new NntpArticleParser("backfiller.test");
            var destuffed = Encoding.ASCII.GetBytes(
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: <m9-missing-subject@example.test>\r\n" +
                "Newsgroups: alt.test\r\n" +
                "From: user@example.test\r\n" +
                "\r\n" +
                "body\r\n");

            var created = ArticleRecordFactory.TryCreate(parser, destuffed);
            Assert.False(created.IsAccepted);
            Assert.Equal(NntpArticleParseFailureCode.MissingSubject, created.ParseFailure);
            Assert.Equal(ArticleParseStatus.None, created.Record.ParseStatus);

            await using var authority = ArticleRetentionAuthorityTests.Create(new ManualTimeProvider(Start), maxBytes: 1024 * 1024);
            var retain = authority.RetainCanonical(
                "<m9-missing-subject@example.test>",
                Guid.NewGuid(),
                created.Record,
                created.SelectedDateHeaderName);
            Assert.Equal(ArticleRetentionKind.InvalidPayload, retain.Kind);

            ArticleRetentionAuthorityTests.AssertNotFound(authority, "<m9-missing-subject@example.test>");
        }

        /// <summary>A valid CanonicalV1 article is retained and claimable with From/Subject present.</summary>
        [Fact]
        public async Task Valid_canonical_article_is_retained_and_claimable()
        {
            await using var authority = ArticleRetentionAuthorityTests.Create(new ManualTimeProvider(Start), maxBytes: 1024 * 1024);
            var prepared = RetentionTestArticles.RetainPrepared(authority, "<m9-valid@example.test>");
            Assert.Equal(ArticleParseStatus.CanonicalV1, prepared.Record.ParseStatus);
            Assert.False(prepared.Record.Subject.IsEmpty);
            Assert.False(prepared.Record.From.IsEmpty);
            using var claim = ArticleRetentionAuthorityTests.Claim(authority, prepared.MessageId, prepared.ArtData);
            Assert.True(claim.ArticleBytes.Span.SequenceEqual(prepared.ArtData));
        }
    }
}

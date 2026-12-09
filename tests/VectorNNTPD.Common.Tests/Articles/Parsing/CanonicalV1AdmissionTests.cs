using System.Text;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;

namespace VectorNNTPD.Common.Tests.Articles.Parsing
{
    /// <summary>
    /// CanonicalV1 admission contract (M9): mandatory From/Subject, supported syntax, US-ASCII header bodies.
    /// </summary>
    public sealed class CanonicalV1AdmissionTests
    {
        /// <summary>Parser local identity used for Path classification.</summary>
        private const string LocalFqdn = "backfiller01.usenet.ninja";

        /// <summary>Valid article with From and Subject is accepted and materializes as CanonicalV1.</summary>
        [Fact]
        public void Valid_article_with_from_and_subject_is_admitted()
        {
            var created = TryCreate(ValidHeaders());
            Assert.True(created.IsAccepted);
            Assert.Equal(ArticleParseStatus.CanonicalV1, created.Record.ParseStatus);
            Assert.Equal("user@example.test"u8.ToArray(), created.Record.From.ToArray());
            Assert.Equal("hello"u8.ToArray(), created.Record.Subject.ToArray());
        }

        /// <summary>Missing From is rejected as MissingFrom and never CanonicalV1.</summary>
        [Fact]
        public void Missing_from_is_rejected()
        {
            AssertRejected(ValidHeaders(includeFrom: false), NntpArticleParseFailureCode.MissingFrom);
        }

        /// <summary>Missing Subject is rejected as MissingSubject.</summary>
        [Fact]
        public void Missing_subject_is_rejected()
        {
            AssertRejected(ValidHeaders(includeSubject: false), NntpArticleParseFailureCode.MissingSubject);
        }

        /// <summary>Both From and Subject missing fails on From first (validation order).</summary>
        [Fact]
        public void Both_from_and_subject_missing_rejects_missing_from()
        {
            AssertRejected(ValidHeaders(includeFrom: false, includeSubject: false), NntpArticleParseFailureCode.MissingFrom);
        }

        /// <summary>Empty From value is InvalidFrom.</summary>
        [Fact]
        public void Empty_from_is_rejected()
        {
            AssertRejected(ValidHeaders(from: "From:"), NntpArticleParseFailureCode.InvalidFrom);
        }

        /// <summary>Empty Subject value is InvalidSubject.</summary>
        [Fact]
        public void Empty_subject_is_rejected()
        {
            AssertRejected(ValidHeaders(subject: "Subject:"), NntpArticleParseFailureCode.InvalidSubject);
        }

        /// <summary>Whitespace-only From is InvalidFrom.</summary>
        [Fact]
        public void Whitespace_only_from_is_rejected()
        {
            AssertRejected(ValidHeaders(from: "From: \t  "), NntpArticleParseFailureCode.InvalidFrom);
        }

        /// <summary>Whitespace-only Subject is InvalidSubject.</summary>
        [Fact]
        public void Whitespace_only_subject_is_rejected()
        {
            AssertRejected(ValidHeaders(subject: "Subject: \t  "), NntpArticleParseFailureCode.InvalidSubject);
        }

        /// <summary>Header-name case variations for From and Subject are accepted.</summary>
        [Fact]
        public void From_and_subject_header_names_are_case_insensitive()
        {
            var created = TryCreate(
            [
                "Date: Fri, 23 Aug 2024 07:30:10 +0000",
                "Message-ID: <case@example.test>",
                "Newsgroups: alt.test",
                "FROM: user@example.test",
                "subject: Case",
            ]);
            Assert.True(created.IsAccepted);
            Assert.Equal("Case"u8.ToArray(), created.Record.Subject.ToArray());
        }

        /// <summary>Duplicate From is rejected.</summary>
        [Fact]
        public void Duplicate_from_is_rejected()
        {
            AssertRejected(
                [
                    "Date: Fri, 23 Aug 2024 07:30:10 +0000",
                    "Message-ID: <dup-from@example.test>",
                    "Newsgroups: alt.test",
                    "From: a@example.test",
                    "From: b@example.test",
                    "Subject: s",
                ],
                NntpArticleParseFailureCode.DuplicateFrom);
        }

        /// <summary>Duplicate Subject is rejected.</summary>
        [Fact]
        public void Duplicate_subject_is_rejected()
        {
            AssertRejected(
                [
                    "Date: Fri, 23 Aug 2024 07:30:10 +0000",
                    "Message-ID: <dup-subject@example.test>",
                    "Newsgroups: alt.test",
                    "From: user@example.test",
                    "Subject: one",
                    "Subject: two",
                ],
                NntpArticleParseFailureCode.DuplicateSubject);
        }

        /// <summary>Valid mailbox and display-name forms are accepted.</summary>
        [Theory]
        [InlineData("user@example.test")]
        [InlineData("poster <user@example.test>")]
        [InlineData("\"Quoted Name\" <user@example.test>")]
        public void Valid_from_forms_are_accepted(string fromValue)
        {
            var created = TryCreate(ValidHeaders(from: "From: " + fromValue));
            Assert.True(created.IsAccepted);
        }

        /// <summary>Malformed mailbox (no medial @) is InvalidFrom.</summary>
        [Fact]
        public void Malformed_from_mailbox_is_rejected()
        {
            AssertRejected(ValidHeaders(from: "From: not-an-address"), NntpArticleParseFailureCode.InvalidFrom);
        }

        /// <summary>Ordinary ASCII Subject with punctuation is accepted.</summary>
        [Fact]
        public void Ordinary_ascii_subject_with_punctuation_is_accepted()
        {
            var created = TryCreate(ValidHeaders(subject: "Subject: Re: hello, world! (test)"));
            Assert.True(created.IsAccepted);
            Assert.Equal("Re: hello, world! (test)"u8.ToArray(), created.Record.Subject.ToArray());
        }

        /// <summary>Embedded HTAB in Subject is accepted as WSP (RFC 5322 unstructured).</summary>
        [Fact]
        public void Subject_with_embedded_htab_is_accepted()
        {
            var created = TryCreate(ValidHeaders(subject: "Subject: with a |\t| tab"));
            Assert.True(created.IsAccepted);
            Assert.Equal("with a |\t| tab"u8.ToArray(), created.Record.Subject.ToArray());
        }

        /// <summary>From with HTAB around a display-name mailbox remains valid after unfold.</summary>
        [Fact]
        public void From_with_htab_around_mailbox_is_accepted()
        {
            var article = Encoding.ASCII.GetBytes(
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: <htab-from@example.test>\r\n" +
                "Newsgroups: alt.test\r\n" +
                "From: Name\t<user@example.test>\r\n" +
                "Subject: s\r\n" +
                "\r\n" +
                "body\r\n");
            var created = ArticleRecordFactory.TryCreate(new NntpArticleParser(LocalFqdn), article);
            Assert.True(created.IsAccepted);
        }

        /// <summary>Valid folded Subject is accepted.</summary>
        [Fact]
        public void Folded_subject_is_accepted()
        {
            var article = Encoding.ASCII.GetBytes(
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: <fold-subject@example.test>\r\n" +
                "Newsgroups: alt.test\r\n" +
                "From: user@example.test\r\n" +
                "Subject: hello\r\n" +
                " world\r\n" +
                "\r\n" +
                "body\r\n");
            var created = ArticleRecordFactory.TryCreate(new NntpArticleParser(LocalFqdn), article);
            Assert.True(created.IsAccepted);
        }

        /// <summary>Invalid Subject fold (CRLF without continuation whitespace) is rejected.</summary>
        [Fact]
        public void Invalid_subject_fold_is_rejected()
        {
            var article = Encoding.ASCII.GetBytes(
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: <bad-fold@example.test>\r\n" +
                "Newsgroups: alt.test\r\n" +
                "From: user@example.test\r\n" +
                "Subject: hello\r\n" +
                "world\r\n" +
                "\r\n" +
                "body\r\n");
            // Without leading WSP, "world" is a new header without a colon → MissingHeaderBodySeparator or MalformedHeader.
            var parse = new NntpArticleParser(LocalFqdn).Parse(article);
            Assert.False(parse.IsAccepted);
        }

        /// <summary>ASCII-only header bodies are accepted.</summary>
        [Fact]
        public void Ascii_only_header_bodies_are_accepted()
        {
            var created = TryCreate(ValidHeaders());
            Assert.True(created.IsAccepted);
        }

        /// <summary>High-bit byte in From is rejected as NonAsciiHeaderBody.</summary>
        [Fact]
        public void High_bit_in_from_is_rejected()
        {
            var article = BuildArticleWithHighByteInHeader("From: user", 0xE9, "@example.test\r\nSubject: s\r\n");
            var parse = new NntpArticleParser(LocalFqdn).Parse(article);
            Assert.False(parse.IsAccepted);
            Assert.Equal(NntpArticleParseFailureCode.NonAsciiHeaderBody, parse.FailureCode);
        }

        /// <summary>High-bit byte in Subject is rejected as NonAsciiHeaderBody.</summary>
        [Fact]
        public void High_bit_in_subject_is_rejected()
        {
            var article = BuildArticleWithHighByteInHeader("Subject: caf", 0xE9, "\r\n");
            var parse = new NntpArticleParser(LocalFqdn).Parse(article);
            Assert.False(parse.IsAccepted);
            Assert.Equal(NntpArticleParseFailureCode.NonAsciiHeaderBody, parse.FailureCode);
        }

        /// <summary>High-bit byte in another header is rejected as NonAsciiHeaderBody.</summary>
        [Fact]
        public void High_bit_in_extension_header_is_rejected()
        {
            var article = BuildArticleWithHighByteInHeader("X-Extra: high", 0x80, "bit\r\n");
            var parse = new NntpArticleParser(LocalFqdn).Parse(article);
            Assert.False(parse.IsAccepted);
            Assert.Equal(NntpArticleParseFailureCode.NonAsciiHeaderBody, parse.FailureCode);
        }

        /// <summary>High-bit byte on a Subject continuation line is rejected on the raw physical line.</summary>
        [Fact]
        public void High_bit_in_subject_continuation_is_rejected()
        {
            var prefix = Encoding.ASCII.GetBytes(
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: <fold-high@example.test>\r\n" +
                "Newsgroups: alt.test\r\n" +
                "From: user@example.test\r\n" +
                "Subject: hello\r\n ");
            var high = new byte[] { 0xE9 };
            var suffix = "\r\n\r\nbody\r\n"u8;
            var article = new byte[prefix.Length + high.Length + suffix.Length];
            prefix.CopyTo(article);
            high.CopyTo(article.AsSpan(prefix.Length));
            suffix.CopyTo(article.AsSpan(prefix.Length + high.Length));

            var parse = new NntpArticleParser(LocalFqdn).Parse(article);
            Assert.False(parse.IsAccepted);
            Assert.Equal(NntpArticleParseFailureCode.NonAsciiHeaderBody, parse.FailureCode);
        }

        /// <summary>High-bit bytes in the article body remain accepted under the existing body contract.</summary>
        [Fact]
        public void High_bit_in_article_body_is_still_accepted()
        {
            var headerBytes = BuildArticlePrefix(ValidHeaders());
            byte[] body = [0xFF, (byte)'\r', (byte)'\n'];
            var article = new byte[headerBytes.Length + body.Length];
            headerBytes.CopyTo(article);
            body.CopyTo(article.AsSpan(headerBytes.Length));

            var created = ArticleRecordFactory.TryCreate(new NntpArticleParser(LocalFqdn), article);
            Assert.True(created.IsAccepted);
            Assert.Contains((byte)0xFF, created.Record.ArtData.Span[created.Record.Framing.BodyStart..].ToArray());
        }

        /// <summary>Replacement/normalization cannot make a high-bit header pass — rejection is on raw bytes.</summary>
        [Fact]
        public void High_bit_header_is_not_normalized_into_acceptance()
        {
            var article = BuildArticleWithHighByteInHeader("Subject: caf", 0xE9, "\r\n");
            var parse = new NntpArticleParser(LocalFqdn).Parse(article);
            Assert.False(parse.IsAccepted);
            Assert.Equal(NntpArticleParseFailureCode.NonAsciiHeaderBody, parse.FailureCode);
        }

        /// <summary>Builds a minimal valid CanonicalV1 header set.</summary>
        private static string[] ValidHeaders(
            bool includeFrom = true,
            bool includeSubject = true,
            string? from = null,
            string? subject = null)
        {
            var list = new List<string>
            {
                "Date: Fri, 23 Aug 2024 07:30:10 +0000",
                "Message-ID: <m9@example.test>",
                "Newsgroups: alt.test",
            };
            if (includeFrom)
            {
                list.Add(from ?? "From: user@example.test");
            }

            if (includeSubject)
            {
                list.Add(subject ?? "Subject: hello");
            }

            return [.. list];
        }

        /// <summary>Asserts factory rejection with the expected parse failure.</summary>
        private static void AssertRejected(IReadOnlyList<string> headers, NntpArticleParseFailureCode expected)
        {
            var created = TryCreate(headers);
            Assert.False(created.IsAccepted);
            Assert.Equal(expected, created.ParseFailure);
            Assert.Equal(ArticleParseStatus.None, created.Record.ParseStatus);
            Assert.Equal(0, created.Record.ArtSize);
        }

        /// <summary>Runs ArticleRecordFactory.TryCreate on the supplied headers.</summary>
        private static ArticleRecordCreateResult TryCreate(IReadOnlyList<string> headers)
            => ArticleRecordFactory.TryCreate(new NntpArticleParser(LocalFqdn), BuildArticle(headers));

        /// <summary>Builds CRLF article bytes with an empty body line.</summary>
        private static byte[] BuildArticle(IReadOnlyList<string> headers)
        {
            var prefix = BuildArticlePrefix(headers);
            var body = "body\r\n"u8;
            var article = new byte[prefix.Length + body.Length];
            prefix.CopyTo(article);
            body.CopyTo(article.AsSpan(prefix.Length));
            return article;
        }

        /// <summary>Header section including the blank separator line.</summary>
        private static byte[] BuildArticlePrefix(IReadOnlyList<string> headers)
        {
            var sb = new StringBuilder();
            foreach (var header in headers)
            {
                _ = sb.Append(header).Append("\r\n");
            }

            _ = sb.Append("\r\n");
            return Encoding.ASCII.GetBytes(sb.ToString());
        }

        /// <summary>
        /// Builds a valid article skeleton with one high-bit byte inserted into a header line.
        /// </summary>
        /// <param name="before">ASCII header text before the high byte (includes the field name).</param>
        /// <param name="highByte">Non-ASCII byte inserted into the header line.</param>
        /// <param name="after">ASCII remainder of that header line, including its CRLF, plus any following headers/CRLF.</param>
        private static byte[] BuildArticleWithHighByteInHeader(string before, byte highByte, string after)
        {
            var head = new StringBuilder();
            _ = head.Append("Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n");
            _ = head.Append("Message-ID: <raw-high@example.test>\r\n");
            _ = head.Append("Newsgroups: alt.test\r\n");
            if (!before.StartsWith("From:", StringComparison.OrdinalIgnoreCase))
            {
                _ = head.Append("From: user@example.test\r\n");
            }

            var prefix = Encoding.ASCII.GetBytes(head.ToString() + before);
            var afterBytes = Encoding.ASCII.GetBytes(after);
            ReadOnlySpan<byte> trailer = after.Contains("Subject:", StringComparison.Ordinal)
                ? "\r\nbody\r\n"u8
                : before.StartsWith("Subject:", StringComparison.OrdinalIgnoreCase)
                    ? "\r\nbody\r\n"u8
                    : "Subject: s\r\n\r\nbody\r\n"u8;

            // When after already ends the header and includes trailing headers, trailer is only blank+body.
            if (after.Contains("Subject:", StringComparison.Ordinal) || before.StartsWith("Subject:", StringComparison.OrdinalIgnoreCase))
            {
                trailer = "\r\nbody\r\n"u8;
            }

            var article = new byte[prefix.Length + 1 + afterBytes.Length + trailer.Length];
            prefix.CopyTo(article);
            article[prefix.Length] = highByte;
            afterBytes.CopyTo(article.AsSpan(prefix.Length + 1));
            trailer.CopyTo(article.AsSpan(prefix.Length + 1 + afterBytes.Length));
            return article;
        }
    }
}

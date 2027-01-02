using System.Text;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Articles.Parsing;

namespace VectorNNTPD.Common.Tests.Articles.OverviewDb
{
    /// <summary>OverviewDB protobuf payload contracts produced from CanonicalV1 ArticleRecord.</summary>
    public sealed class OverviewArticleV1CodecTests
    {
        /// <summary>Local hop used when parsing articles before overview encoding.</summary>
        private const string LocalFqdn = "nntpd01.usenet.ninja";

        /// <summary>
        /// The payload schema is <see cref="OverviewArticleV1.CurrentSchemaVersion"/>, <c>ArticleId</c> is the 32-byte ArtId,
        /// and <c>MessageId</c> is the clear-text id including angle brackets. Those two fields are not the same bytes.
        /// </summary>
        [Fact]
        public void Encode_ContainsArticleIdAndClearTextMessageId_AsDistinctFields()
        {
            var record = CreateRecord(
                Destuffed(
                    "<id@example.test>",
                    body: UniqueBody,
                    newsgroups: "alt.test,rec.test",
                    subject: "overview-subject",
                    from: "poster@example.test",
                    references: "<prev@example.test>"));

            var payload = OverviewArticleV1Codec.Encode(record, 1UL, 1UL);
            var decoded = OverviewArticleV1Codec.Decode(payload);

            Span<byte> artId = stackalloc byte[ArticleId.Length];
            record.ArtId.CopyTo(artId);
            Assert.Equal(OverviewArticleV1.CurrentSchemaVersion, decoded.SchemaVersion);
            Assert.Equal(artId.ToArray(), decoded.ArticleId);
            AssertAsciiEqual("<id@example.test>", decoded.MessageId);
            Assert.NotEqual(decoded.MessageId, decoded.ArticleId);
            Assert.Equal(32, decoded.ArticleId.Length);
            Assert.Equal((byte)'<', decoded.MessageId[0]);
            Assert.Equal((byte)'>', decoded.MessageId[^1]);
        }

        /// <summary>
        /// Subject, From, canonical Date, References, byte count, line count, and every newsgroup token are present, with surrounding spaces removed from group names.
        /// </summary>
        [Fact]
        public void Encode_ContainsCanonicalOverviewFieldsAndAllNewsgroups()
        {
            var record = CreateRecord(
                Destuffed(
                    "<multi@example.test>",
                    body: UniqueBody,
                    newsgroups: "alt.test, rec.test ,comp.test",
                    subject: "overview-subject",
                    from: "poster@example.test",
                    references: "<prev@example.test>"));

            var payload = OverviewArticleV1Codec.Encode(record, 1UL, 1UL);
            var decoded = OverviewArticleV1Codec.Decode(payload);

            AssertAsciiEqual("overview-subject", decoded.Subject);
            AssertAsciiEqual("poster@example.test", decoded.From);
            Assert.True(record.Date.SequenceEqual(decoded.Date));
            AssertAsciiEqual("<prev@example.test>", decoded.References);
            Assert.Equal((uint)record.ArtSize, decoded.Bytes);
            Assert.Equal((uint)record.ArtLines, decoded.Lines);
            AssertAsciiGroups(["alt.test", "rec.test", "comp.test"], decoded.Newsgroups);
            Assert.Equal(record.ArtSize, (int)decoded.Bytes);
            Assert.Equal(record.ArtLines, (int)decoded.Lines);
        }

        /// <summary>
        /// The payload does not contain the unique body token or the full article, the record is 341 bytes, and the payload is 144 bytes.
        /// </summary>
        [Fact]
        public void Encode_DoesNotContainArticleBody_AndRemainsCompact()
        {
            var record = CreateRecord(
                Destuffed(
                    "<body@example.test>",
                    body: UniqueBody,
                    newsgroups: "alt.test"));

            var payload = OverviewArticleV1Codec.Encode(record, 1UL, 1UL);

            Assert.False(OverviewArticleV1Codec.ContainsCompleteArticle(payload, record.ArtData.Span));
            Assert.DoesNotContain(Encoding.ASCII.GetBytes("UNIQUE-OVERVIEW-BODY-TOKEN"), payload);
            Assert.Equal(341, record.ArtSize);
            Assert.Equal(144, payload.Length);
        }

        /// <summary>
        /// Newsgroup tokens stay in source order rather than being sorted.
        /// </summary>
        [Fact]
        public void Encode_PreservesNewsgroupOrder_FromCanonicalHeader()
        {
            var record = CreateRecord(
                Destuffed(
                    "<order@example.test>",
                    newsgroups: "group.z,group.a,group.m"));

            var decoded = OverviewArticleV1Codec.Decode(OverviewArticleV1Codec.Encode(record, 1UL, 1UL));
            AssertAsciiGroups(["group.z", "group.a", "group.m"], decoded.Newsgroups);
        }

        /// <summary>
        /// The overview date is the canonical header value <c>Fri, 23 Aug 2024 05:30:10 +0000</c>, matching <c>ArticleRecord.Date</c>.
        /// It is not the round-trip <c>DateTime</c> text, the original <c>+0200</c> clock time, or the unrewritten offset.
        /// </summary>
        [Fact]
        public void Encode_DateIsCanonicalHeaderValue_NotCanonicalUtcDateTime()
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0200\r\n" +
                "Message-ID: <date-semantics@example.test>\r\n" +
                "Newsgroups: alt.test\r\n" +
                "From: user@example.test\r\nSubject: date-semantics\r\n" +
                "\r\n" +
                "body\r\n";
            var record = CreateRecord(destuffed);
            var payload = OverviewArticleV1Codec.Encode(record, 1UL, 1UL);
            var decoded = OverviewArticleV1Codec.Decode(payload);

            Assert.Equal(new DateTime(2024, 8, 23, 5, 30, 10, DateTimeKind.Utc), record.CanonicalUtc);
            Assert.Equal("Fri, 23 Aug 2024 05:30:10 +0000", Encoding.ASCII.GetString(record.Date));
            Assert.True(record.Date.SequenceEqual(decoded.Date));
            AssertAsciiEqual("Fri, 23 Aug 2024 05:30:10 +0000", decoded.Date);
            Assert.NotEqual(record.CanonicalUtc.ToString("O"), Encoding.ASCII.GetString(decoded.Date));
            Assert.True(decoded.Date.AsSpan().IndexOf("07:30:10"u8) < 0);
            Assert.True(decoded.Date.AsSpan().IndexOf("+0200"u8) < 0);
        }

        /// <summary>
        /// Decoded newsgroups are the trimmed tokens in source order, while the record still stores the original header text including spaces.
        /// </summary>
        [Fact]
        public void Encode_Newsgroups_AreExactTokensInSourceOrder()
        {
            var record = CreateRecord(
                Destuffed(
                    "<groups@example.test>",
                    newsgroups: "group.one, group.two, group.three"));

            var decoded = OverviewArticleV1Codec.Decode(OverviewArticleV1Codec.Encode(record, 1UL, 1UL));
            AssertAsciiGroups(["group.one", "group.two", "group.three"], decoded.Newsgroups);
            Assert.Equal("group.one, group.two, group.three", Encoding.ASCII.GetString(record.Newsgroups));
        }

        /// <summary>
        /// A missing References field encodes as empty octets. Subject and From still come from the article headers.
        /// </summary>
        [Fact]
        public void Encode_MissingReferences_IsEmptyRatherThanInvented()
        {
            var record = CreateRecord(
                Destuffed(
                    "<noref@example.test>",
                    newsgroups: "alt.test"));

            Assert.False(record.Fields.References.IsPresent);
            Assert.True(record.References.IsEmpty);
            var decoded = OverviewArticleV1Codec.Decode(OverviewArticleV1Codec.Encode(record, 1UL, 1UL));
            Assert.Empty(decoded.References);
            AssertAsciiEqual("ingress-test", decoded.Subject);
            AssertAsciiEqual("user@example.test", decoded.From);
        }

        /// <summary>
        /// Encoding the same record twice yields identical bytes, and decoding restores schema version, Message-ID, groups, overview fields, counts, and the 32-byte article id.
        /// </summary>
        [Fact]
        public void EncodeDecode_RoundTrip_IsEquivalent()
        {
            var record = CreateRecord(
                Destuffed(
                    "<roundtrip@example.test>",
                    body: UniqueBody,
                    newsgroups: "alt.test, rec.test",
                    subject: "overview-subject",
                    from: "poster@example.test",
                    references: "<prev@example.test>"));

            var first = OverviewArticleV1Codec.Encode(record, 1UL, 1UL);
            var decoded = OverviewArticleV1Codec.Decode(first);
            var second = OverviewArticleV1Codec.Encode(record, 1UL, 1UL);

            Assert.Equal(first, second);
            Assert.Equal(OverviewArticleV1.CurrentSchemaVersion, decoded.SchemaVersion);
            AssertAsciiEqual("<roundtrip@example.test>", decoded.MessageId);
            AssertAsciiGroups(["alt.test", "rec.test"], decoded.Newsgroups);
            AssertAsciiEqual("overview-subject", decoded.Subject);
            AssertAsciiEqual("poster@example.test", decoded.From);
            Assert.True(record.Date.SequenceEqual(decoded.Date));
            AssertAsciiEqual("<prev@example.test>", decoded.References);
            Assert.Equal((uint)record.ArtSize, decoded.Bytes);
            Assert.Equal((uint)record.ArtLines, decoded.Lines);

            Span<byte> artId = stackalloc byte[ArticleId.Length];
            record.ArtId.CopyTo(artId);
            Assert.Equal(artId.ToArray(), decoded.ArticleId);
            Assert.Equal(decoded.ArticleId, OverviewArticleV1Codec.Decode(second).ArticleId);
        }

        /// <summary>
        /// A CRLF-folded Newsgroups header is accepted, and overview stores each comma-separated group.
        /// </summary>
        [Fact]
        public void FoldedNewsgroups_AreAccepted_AndOverviewStoresEachGroup()
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: <folded-ng@example.test>\r\n" +
                "Newsgroups: group.one, group.two,\r\n" +
                " group.three\r\n" +
                "From: user@example.test\r\nSubject: folded-newsgroups\r\n" +
                "\r\n" +
                "body\r\n";
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser(LocalFqdn),
                Encoding.ASCII.GetBytes(destuffed));

            Assert.True(created.IsAccepted);
            var overview = OverviewArticleV1Codec.Decode(OverviewArticleV1Codec.Encode(created.Record, 1UL, 1UL));
            AssertAsciiGroups(["group.one", "group.two", "group.three"], overview.Newsgroups);
        }

        /// <summary>
        /// ASCII-only Subject octets round-trip unchanged through encode and decode.
        /// </summary>
        [Fact]
        public void EncodeDecode_WhenSubjectIsAscii_PreservesExactBytes()
        {
            var record = CreateRecord(
                Destuffed("<ascii-subject@example.test>", subject: "plain-ascii-subject"));
            var decoded = OverviewArticleV1Codec.Decode(OverviewArticleV1Codec.Encode(record, 1UL, 1UL));

            Assert.True(record.Subject.SequenceEqual(decoded.Subject));
            AssertAsciiEqual("plain-ascii-subject", decoded.Subject);
        }

        /// <summary>
        /// CanonicalV1 admission rejects a UTF-8 multi-byte Subject on the article wire (US-ASCII headers only).
        /// </summary>
        [Fact]
        public void Parse_WhenSubjectIsUtf8MultiByte_RejectsNonAsciiHeaderBody()
        {
            var subject = new byte[] { (byte)'c', (byte)'a', (byte)'f', 0xC3, 0xA9 };
            var parse = new NntpArticleParser(LocalFqdn).Parse(BuildArticleWithSubjectBytes("<utf8-subject@example.test>", subject));
            Assert.False(parse.IsAccepted);
            Assert.Equal(NntpArticleParseFailureCode.NonAsciiHeaderBody, parse.FailureCode);
        }

        /// <summary>
        /// Overview codec preserves non-ASCII Subject octets already on the protobuf wire (not CanonicalV1 admission).
        /// </summary>
        [Fact]
        public void Decode_WhenOverviewSubjectHasUtf8MultiByte_PreservesOctetsAndUtf8Meaning()
        {
            var placeholder = "cafeX"u8; // same length as UTF-8 "café"
            var subject = new byte[] { (byte)'c', (byte)'a', (byte)'f', 0xC3, 0xA9 };
            var payload = EncodeOverviewWithReplacedSubject("<utf8-overview@example.test>", placeholder, subject);
            var decoded = OverviewArticleV1Codec.Decode(payload);

            Assert.Equal(subject, decoded.Subject);
            Assert.Equal("café", Encoding.UTF8.GetString(decoded.Subject));
        }

        /// <summary>
        /// A lone Latin-1 <c>0xE9</c> Subject byte on the overview wire round-trips as that octet, not as UTF-8 U+FFFD.
        /// </summary>
        [Fact]
        public void Decode_WhenOverviewSubjectHasLatin1Byte_PreservesExactOctet()
        {
            var placeholder = "cafe"u8;
            var subject = new byte[] { (byte)'c', (byte)'a', (byte)'f', 0xE9 };
            var payload = EncodeOverviewWithReplacedSubject("<latin1-overview@example.test>", placeholder, subject);
            var decoded = OverviewArticleV1Codec.Decode(payload);

            Assert.Equal(subject, decoded.Subject);
            Assert.Contains((byte)0xE9, decoded.Subject);
            Assert.True(decoded.Subject.AsSpan().IndexOf("\uFFFD"u8) < 0);
            Assert.Contains((byte)0xE9, payload);
        }

        /// <summary>
        /// Multiple high bytes and a malformed UTF-8 sequence round-trip byte-for-byte through the overview codec.
        /// </summary>
        [Fact]
        public void Decode_WhenOverviewSubjectHasHighAndMalformedUtf8Bytes_PreservesExactOctets()
        {
            var placeholder = "xxxxx"u8;
            var subject = new byte[] { (byte)'x', 0x80, 0xFF, 0xC3, (byte)'y' };
            var payload = EncodeOverviewWithReplacedSubject("<binary-overview@example.test>", placeholder, subject);
            var decoded = OverviewArticleV1Codec.Decode(payload);

            Assert.Equal(subject, decoded.Subject);
        }

        /// <summary>
        /// A legacy overview payload that still carries non-UTF-8 Subject octets decodes those octets without replacement.
        /// </summary>
        [Fact]
        public void Decode_WhenLegacyLengthDelimitedSubjectHasHighByte_PreservesOctet()
        {
            var placeholder = "Lx"u8;
            var subject = new byte[] { (byte)'L', 0xE9 };
            var payload = EncodeOverviewWithReplacedSubject("<legacy-high@example.test>", placeholder, subject);
            var decoded = OverviewArticleV1Codec.Decode(payload);
            Assert.Equal(subject, decoded.Subject);
            Assert.Equal(OverviewArticleV1.CurrentSchemaVersion, decoded.SchemaVersion);
        }

        /// <summary>
        /// CanonicalV1 article parse rejects high-bit Subject bytes before any overview encoding.
        /// </summary>
        [Fact]
        public void Parse_WhenSubjectHasHighByte_RejectsNonAsciiHeaderBody()
        {
            var subject = new byte[] { (byte)'L', 0xE9 };
            var parse = new NntpArticleParser(LocalFqdn).Parse(BuildArticleWithSubjectBytes("<reject-high@example.test>", subject));
            Assert.False(parse.IsAccepted);
            Assert.Equal(NntpArticleParseFailureCode.NonAsciiHeaderBody, parse.FailureCode);
        }

        /// <summary>Multi-line body containing a token that must not appear in the overview payload.</summary>
        private const string UniqueBody = "UNIQUE-OVERVIEW-BODY-TOKEN\r\n" +
            "line2-padding-padding-padding-padding-padding-padding\r\n" +
            "line3-padding-padding-padding-padding-padding-padding\r\n";

        /// <summary>
        /// Builds a destuffed article. A null or empty <paramref name="references"/> omits the References header.
        /// </summary>
        /// <param name="messageId">Message-ID header value.</param>
        /// <param name="body">Body text. Defaults to <c>body</c> plus CRLF.</param>
        /// <param name="newsgroups">Newsgroups header value.</param>
        /// <param name="subject">Subject header value.</param>
        /// <param name="from">From header value.</param>
        /// <param name="references">References header value, or null or empty to omit the header.</param>
        /// <returns>The destuffed article text.</returns>
        private static string Destuffed(
            string messageId,
            string body = "body\r\n",
            string newsgroups = "alt.test",
            string subject = "ingress-test",
            string from = "user@example.test",
            string? references = null)
        {
            var referencesHeader = string.IsNullOrEmpty(references)
                ? string.Empty
                : "References: " + references + "\r\n";
            return
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: " + messageId + "\r\n" +
                "Newsgroups: " + newsgroups + "\r\n" +
                "From: " + from + "\r\n" +
                "Subject: " + subject + "\r\n" +
                referencesHeader +
                "\r\n" +
                body;
        }

        /// <summary>
        /// Builds destuffed article bytes with an arbitrary Subject value (may include <c>0x80</c>–<c>0xFF</c>).
        /// </summary>
        /// <param name="messageId">Message-ID header value.</param>
        /// <param name="subject">Subject header value octets.</param>
        /// <returns>Destuffed article bytes.</returns>
        private static byte[] BuildArticleWithSubjectBytes(string messageId, ReadOnlySpan<byte> subject)
        {
            var prefix = Encoding.ASCII.GetBytes(
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: " + messageId + "\r\n" +
                "Newsgroups: alt.test\r\n" +
                "From: user@example.test\r\nSubject: ");
            var suffix = "\r\n\r\nbody\r\n"u8;
            var article = new byte[prefix.Length + subject.Length + suffix.Length];
            prefix.CopyTo(article);
            subject.CopyTo(article.AsSpan(prefix.Length));
            suffix.CopyTo(article.AsSpan(prefix.Length + subject.Length));
            return article;
        }

        /// <summary>
        /// Encodes a valid CanonicalV1 article then overwrites the overview Subject field octets in place.
        /// </summary>
        /// <remarks>
        /// Used to exercise overview codec octet preservation for legacy/non-ASCII Subject payloads without
        /// admitting those bytes through CanonicalV1 article parse.
        /// </remarks>
        private static byte[] EncodeOverviewWithReplacedSubject(
            string messageId,
            ReadOnlySpan<byte> asciiPlaceholderSubject,
            ReadOnlySpan<byte> replacementSubject)
        {
            Assert.Equal(asciiPlaceholderSubject.Length, replacementSubject.Length);
            var record = CreateRecord(
                Destuffed(messageId, subject: Encoding.ASCII.GetString(asciiPlaceholderSubject)));
            var payload = OverviewArticleV1Codec.Encode(record, 1UL, 1UL);
            var index = payload.AsSpan().IndexOf(asciiPlaceholderSubject);
            Assert.True(index >= 0, "ASCII placeholder Subject was not found in the overview payload.");
            replacementSubject.CopyTo(payload.AsSpan(index));
            return payload;
        }

        /// <summary>
        /// Parses <paramref name="destuffed"/> with <see cref="LocalFqdn"/> and returns the accepted record.
        /// </summary>
        /// <param name="destuffed">Destuffed article text.</param>
        /// <returns>The accepted canonical record.</returns>
        private static ArticleRecord CreateRecord(string destuffed)
        {
            return CreateRecordFromBytes(Encoding.ASCII.GetBytes(destuffed));
        }

        /// <summary>
        /// Parses <paramref name="destuffed"/> with <see cref="LocalFqdn"/> and returns the accepted record.
        /// </summary>
        /// <param name="destuffed">Destuffed article bytes.</param>
        /// <returns>The accepted canonical record.</returns>
        private static ArticleRecord CreateRecordFromBytes(byte[] destuffed)
        {
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser(LocalFqdn),
                destuffed);
            Assert.True(created.IsAccepted);
            return created.Record;
        }

        /// <summary>Asserts <paramref name="actual"/> equals the ASCII encoding of <paramref name="expected"/>.</summary>
        /// <param name="expected">Expected ASCII text.</param>
        /// <param name="actual">Decoded overview field octets.</param>
        private static void AssertAsciiEqual(string expected, byte[] actual)
            => Assert.Equal(Encoding.ASCII.GetBytes(expected), actual);

        /// <summary>
        /// Schema version 2 round-trips producer identity and sequence.
        /// </summary>
        [Fact]
        public void EncodeDecode_SchemaVersion2_PreservesProducerIdentityAndSequence()
        {
            var record = CreateRecord(Destuffed("<producer@example.test>"));
            var decoded = OverviewArticleV1Codec.Decode(OverviewArticleV1Codec.Encode(record, 42UL, 7UL));
            Assert.Equal(2u, decoded.SchemaVersion);
            Assert.Equal(42UL, decoded.ProducerId);
            Assert.Equal(7UL, decoded.ProducerSeq);
        }

        /// <summary>Zero producer identity or sequence is rejected at encode and decode.</summary>
        [Fact]
        public void Encode_RejectsZeroProducerIdentityOrSequence()
        {
            var record = CreateRecord(Destuffed("<zero@example.test>"));
            Assert.Throws<ArgumentException>(() => OverviewArticleV1Codec.Encode(record, 0UL, 1UL));
            Assert.Throws<ArgumentException>(() => OverviewArticleV1Codec.Encode(record, 1UL, 0UL));
        }

        /// <summary>Unsupported schema versions are rejected.</summary>
        [Fact]
        public void Decode_RejectsUnsupportedSchemaVersion()
        {
            var record = CreateRecord(Destuffed("<version@example.test>"));
            var payload = OverviewArticleV1Codec.Encode(record, 1UL, 1UL);
            Assert.Equal(0x08, payload[0]);
            Assert.Equal(0x02, payload[1]);
            payload[1] = 0x01;
            var ex = Assert.Throws<InvalidOperationException>(() => OverviewArticleV1Codec.Decode(payload));
            Assert.Contains("schema version", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>Zero producer identity or sequence on the wire is rejected.</summary>
        [Fact]
        public void Decode_RejectsZeroProducerIdentityOrSequence()
        {
            var record = CreateRecord(Destuffed("<zero-wire@example.test>"));
            var payload = OverviewArticleV1Codec.Encode(record, 1UL, 1UL);
            var producerIdIndex = payload.AsSpan().LastIndexOf(new byte[] { 0x58, 0x01 });
            Assert.True(producerIdIndex >= 0);
            payload[producerIdIndex + 1] = 0x00;
            var zeroId = Assert.Throws<InvalidOperationException>(() => OverviewArticleV1Codec.Decode(payload));
            Assert.Contains("producer", zeroId.Message, StringComparison.OrdinalIgnoreCase);

            payload = OverviewArticleV1Codec.Encode(record, 1UL, 1UL);
            var producerSeqIndex = payload.AsSpan().LastIndexOf(new byte[] { 0x60, 0x01 });
            Assert.True(producerSeqIndex >= 0);
            payload[producerSeqIndex + 1] = 0x00;
            var zeroSeq = Assert.Throws<InvalidOperationException>(() => OverviewArticleV1Codec.Decode(payload));
            Assert.Contains("producer", zeroSeq.Message, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>Asserts decoded newsgroup tokens match ASCII group names in order.</summary>
        /// <param name="expected">Expected group names.</param>
        /// <param name="actual">Decoded newsgroup token octets.</param>
        private static void AssertAsciiGroups(string[] expected, IReadOnlyList<byte[]> actual)
        {
            Assert.Equal(expected.Length, actual.Count);
            for (var i = 0; i < expected.Length; i++)
            {
                AssertAsciiEqual(expected[i], actual[i]);
            }
        }
    }
}

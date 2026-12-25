using VectorNNTPD.Common.Articles.DateParser;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.Common.Articles.Validation;

namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Deterministic OverviewDB metadata canonicalisation applied once before serialization.
    /// </summary>
    /// <remarks>
    /// Message-ID case is preserved. Folded headers are unfolded. Remaining HTAB becomes SP.
    /// Newsgroup names are ASCII-lowercased. Invalid metadata is rejected rather than truncated.
    /// </remarks>
    internal static class OverviewArticleCanonicaliser
    {
        private const int MaxNewsgroupCount = 256;
        private const int MaxNewsgroupNameLength = 256;
        private const int MinMessageIdLength = 5;
        private const int MaxMessageIdLength = 250;
        private const int CanonicalDateLength = 31;

        /// <summary>
        /// Canonicalises <paramref name="record"/> or throws <see cref="OverviewCanonicalisationException"/>.
        /// </summary>
        /// <param name="record">Accepted CanonicalV1 article.</param>
        /// <returns>Canonical overview fields.</returns>
        public static OverviewCanonicalArticle Canonicalise(in ArticleRecord record)
        {
            var messageId = CanonicaliseMessageId(record.MessageId);
            Span<byte> articleId = stackalloc byte[ArticleId.Length];
            ArticleId.FromMessageId(messageId).CopyTo(articleId);

            return new OverviewCanonicalArticle
            {
                ArticleId = articleId.ToArray(),
                MessageId = messageId,
                Newsgroups = CanonicaliseNewsgroups(record.Newsgroups),
                Subject = CanonicaliseOverviewField(record.Subject, "Subject"),
                From = CanonicaliseOverviewField(record.From, "From"),
                Date = CanonicaliseDate(record.Date),
                References = CanonicaliseOverviewField(record.References, "References"),
                Bytes = (uint)Math.Max(record.ArtSize, 0),
                Lines = (uint)Math.Max(record.ArtLines, 0),
            };
        }

        private static byte[] CanonicaliseMessageId(ReadOnlySpan<byte> raw)
        {
            var unfolded = Unfold(raw, "Message-ID");
            if (unfolded.Length is < MinMessageIdLength or > MaxMessageIdLength
                || !NntpMessageIdValidation.IsValidMessageId(unfolded))
            {
                throw new OverviewCanonicalisationException("OverviewDB Message-ID is invalid after unfolding.");
            }

            for (var i = 1; i < unfolded.Length - 1; i++)
            {
                var b = unfolded[i];
                if (b is < 0x21 or > 0x7E || b == (byte)'<' || b == (byte)'>')
                {
                    throw new OverviewCanonicalisationException("OverviewDB Message-ID contains a forbidden octet.");
                }
            }

            return unfolded;
        }

        private static byte[][] CanonicaliseNewsgroups(ReadOnlySpan<byte> raw)
        {
            var unfolded = Unfold(raw, "Newsgroups");
            var names = new List<byte[]>();
            ReadOnlySpan<byte> remaining = unfolded;
            while (!remaining.IsEmpty)
            {
                var comma = remaining.IndexOf((byte)',');
                var token = comma < 0 ? remaining : remaining[..comma];
                remaining = comma < 0 ? default : remaining[(comma + 1)..];
                token = TrimAsciiWhitespace(token);
                if (token.IsEmpty)
                {
                    throw new OverviewCanonicalisationException("OverviewDB newsgroup list contains an empty name.");
                }

                var canonical = new byte[token.Length];
                for (var i = 0; i < token.Length; i++)
                {
                    var b = token[i];
                    canonical[i] = b is >= (byte)'A' and <= (byte)'Z' ? (byte)(b + 32) : b;
                }

                if (!IsCanonicalNewsgroup(canonical))
                {
                    throw new OverviewCanonicalisationException("OverviewDB newsgroup name is not canonical.");
                }

                for (var i = 0; i < names.Count; i++)
                {
                    if (canonical.AsSpan().SequenceEqual(names[i]))
                    {
                        throw new OverviewCanonicalisationException("OverviewDB newsgroup list contains a duplicate name.");
                    }
                }

                names.Add(canonical);
            }

            if (names.Count is < 1 or > MaxNewsgroupCount)
            {
                throw new OverviewCanonicalisationException("OverviewDB newsgroup count is invalid.");
            }

            return [.. names];
        }

        private static byte[] CanonicaliseOverviewField(ReadOnlySpan<byte> raw, string fieldName)
        {
            var unfolded = Unfold(raw, fieldName);
            for (var i = 0; i < unfolded.Length; i++)
            {
                if (unfolded[i] == (byte)'\t')
                {
                    unfolded[i] = (byte)' ';
                }
            }

            foreach (var b in unfolded)
            {
                if (b is (byte)'\t' or (byte)'\r' or (byte)'\n' or 0 || b > 0x7E)
                {
                    throw new OverviewCanonicalisationException($"OverviewDB {fieldName} contains a forbidden octet.");
                }
            }

            return unfolded;
        }

        private static byte[] CanonicaliseDate(ReadOnlySpan<byte> raw)
        {
            var unfolded = Unfold(raw, "Date");
            if (unfolded.Length != CanonicalDateLength
                || !NewsDateParser.TryGetCanonicalUtc(unfolded, out var utc, out _))
            {
                throw new OverviewCanonicalisationException("OverviewDB Date is not a canonical UTC timestamp.");
            }

            Span<byte> formatted = stackalloc byte[40];
            if (!NewsDateParser.TryFormatCanonicalRfc5322Utc(utc, formatted, out var written)
                || written != CanonicalDateLength
                || !unfolded.AsSpan().SequenceEqual(formatted[..written]))
            {
                throw new OverviewCanonicalisationException("OverviewDB Date is not the canonical 31-byte UTC form.");
            }

            return unfolded;
        }

        private static byte[] Unfold(ReadOnlySpan<byte> raw, string fieldName)
        {
            var destination = new byte[Math.Max(raw.Length, 1)];
            if (!NntpArticleHeaderValueUnfolder.TryUnfold(raw, destination, out var written))
            {
                throw new OverviewCanonicalisationException($"OverviewDB {fieldName} could not be unfolded.");
            }

            if (written == destination.Length)
            {
                return destination;
            }

            var exact = new byte[written];
            destination.AsSpan(0, written).CopyTo(exact);
            return exact;
        }

        private static ReadOnlySpan<byte> TrimAsciiWhitespace(ReadOnlySpan<byte> value)
        {
            while (!value.IsEmpty && value[0] is (byte)' ' or (byte)'\t')
            {
                value = value[1..];
            }

            while (!value.IsEmpty && value[^1] is (byte)' ' or (byte)'\t')
            {
                value = value[..^1];
            }

            return value;
        }

        private static bool IsCanonicalNewsgroup(ReadOnlySpan<byte> name)
        {
            if (name.Length is < 1 or > MaxNewsgroupNameLength)
            {
                return false;
            }

            var componentLength = 0;
            for (var i = 0; i < name.Length; i++)
            {
                var b = name[i];
                if (b == (byte)'.')
                {
                    if (componentLength == 0)
                    {
                        return false;
                    }

                    componentLength = 0;
                    continue;
                }

                if (b is not ((>= (byte)'a' and <= (byte)'z')
                    or (>= (byte)'0' and <= (byte)'9')
                    or (byte)'+'
                    or (byte)'-'
                    or (byte)'_'))
                {
                    return false;
                }

                componentLength++;
            }

            return componentLength > 0;
        }
    }
}

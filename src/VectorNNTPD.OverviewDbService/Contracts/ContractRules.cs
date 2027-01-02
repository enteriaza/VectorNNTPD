using System.Globalization;

namespace VectorNNTPD.OverviewDbService.Contracts
{
    /// <summary>
    /// Field validation shared by ingestion and log payloads.
    /// </summary>
    public static class ContractRules
    {
        /// <summary>
        /// Validates exact Message-ID octets without rewriting them.
        /// </summary>
        /// <param name="messageId">Candidate octets.</param>
        /// <returns><see langword="true"/> when the octets can be stored as identity.</returns>
        public static bool IsAcceptableMessageId(ReadOnlySpan<byte> messageId)
        {
            if (messageId.Length is < OverviewDbLimits.MinMessageIdLength or > OverviewDbLimits.MaxMessageIdLength)
            {
                return false;
            }

            if (messageId[0] != (byte)'<' || messageId[^1] != (byte)'>')
            {
                return false;
            }

            for (var i = 1; i < messageId.Length - 1; i++)
            {
                var b = messageId[i];
                if (b is < 0x21 or > 0x7E || b == (byte)'<' || b == (byte)'>')
                {
                    return false;
                }
            }

            return messageId.Length > 2;
        }

        /// <summary>
        /// Validates a canonical RFC 5536 newsgroup name.
        /// </summary>
        /// <param name="name">Candidate octets. Uppercase ASCII is rejected.</param>
        /// <returns><see langword="true"/> when the name is canonical and well formed.</returns>
        public static bool IsCanonicalNewsgroup(ReadOnlySpan<byte> name)
        {
            if (name.Length is < 1 or > OverviewDbLimits.MaxNewsgroupNameLength)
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

                if (!IsComponentChar(b))
                {
                    return false;
                }

                componentLength++;
            }

            return componentLength > 0;
        }

        /// <summary>
        /// Returns whether an overview field contains a forbidden separator or control octet.
        /// </summary>
        /// <param name="field">Subject, From, References, or raw Date octets.</param>
        /// <returns><see langword="true"/> when the field can be stored.</returns>
        public static bool IsAcceptableOverviewField(ReadOnlySpan<byte> field)
        {
            foreach (var b in field)
            {
                if (b is (byte)'\t' or (byte)'\r' or (byte)'\n' or 0)
                {
                    return false;
                }
            }

            return true;
        }

        /// <summary>
        /// Validates Date mode, raw Date length, and canonical timestamp together.
        /// </summary>
        /// <param name="sourceKind">Live or Historical.</param>
        /// <param name="dateMode">Canonical or Raw.</param>
        /// <param name="canonicalUtc">Signed Unix seconds.</param>
        /// <param name="dateRaw">Raw Date octets.</param>
        /// <returns>The validation error, or <see cref="ContractError.None"/>.</returns>
        public static ContractError ValidateDate(SourceKind sourceKind, DateMode dateMode, long canonicalUtc, ReadOnlySpan<byte> dateRaw)
        {
            if (sourceKind == SourceKind.Live && dateMode != DateMode.Canonical)
            {
                return ContractError.InvalidField;
            }

            if (dateMode == DateMode.Canonical)
            {
                if (!dateRaw.IsEmpty || !CanonicalDate.CanFormat(canonicalUtc))
                {
                    return ContractError.InvalidField;
                }

                return ContractError.None;
            }

            if (dateMode != DateMode.Raw)
            {
                return ContractError.InvalidField;
            }

            if (dateRaw.Length is < 1 or > OverviewDbLimits.MaxDateRawLength || !IsAcceptableOverviewField(dateRaw))
            {
                return ContractError.InvalidField;
            }

            return ContractError.None;
        }

        /// <summary>
        /// Validates a relative manifest path.
        /// </summary>
        /// <param name="path">Path octets.</param>
        /// <returns><see langword="true"/> when the path is acceptable.</returns>
        public static bool IsAcceptableManifestPath(ReadOnlySpan<byte> path)
        {
            if (path.Length is < 1 or > OverviewDbLimits.MaxManifestPathLength || path[0] == (byte)'/' || path[^1] == (byte)'/')
            {
                return false;
            }

            var segmentStart = 0;
            for (var i = 0; i <= path.Length; i++)
            {
                if (i < path.Length)
                {
                    var b = path[i];
                    if (b is 0 or (byte)'\\' || b < 0x21 || b > 0x7E)
                    {
                        return false;
                    }

                    if (b != (byte)'/')
                    {
                        continue;
                    }
                }

                var segment = path[segmentStart..i];
                if (segment.IsEmpty || segment.SequenceEqual("."u8) || segment.SequenceEqual(".."u8))
                {
                    return false;
                }

                segmentStart = i + 1;
            }

            return true;
        }

        /// <summary>
        /// Parses an unsigned decimal overview count with no leading zeros.
        /// </summary>
        /// <param name="text">Decimal octets.</param>
        /// <param name="value">Parsed value.</param>
        /// <returns><see langword="true"/> when the text is canonical decimal.</returns>
        public static bool TryParseOverviewCount(ReadOnlySpan<byte> text, out uint value)
        {
            value = 0;
            if (text.IsEmpty || (text.Length > 1 && text[0] == (byte)'0'))
            {
                return false;
            }

            ulong parsed = 0;
            foreach (var b in text)
            {
                if (b is < (byte)'0' or > (byte)'9')
                {
                    return false;
                }

                parsed = (parsed * 10) + (uint)(b - (byte)'0');
                if (parsed > uint.MaxValue)
                {
                    return false;
                }
            }

            value = (uint)parsed;
            return true;
        }

        private static bool IsComponentChar(byte b) =>
            b is (>= (byte)'a' and <= (byte)'z')
                or (>= (byte)'0' and <= (byte)'9')
                or (byte)'+'
                or (byte)'-'
                or (byte)'_';
    }

    /// <summary>
    /// Canonical 31-byte UTC Date used by live records and matching historical Dates.
    /// </summary>
    public static class CanonicalDate
    {
        private const long MinUnixSeconds = -62135596800;
        private const long MaxUnixSeconds = 253402300799;

        /// <summary>
        /// Returns whether <paramref name="canonicalUtc"/> can be formatted as the canonical Date.
        /// </summary>
        /// <param name="canonicalUtc">Signed Unix seconds.</param>
        /// <returns><see langword="true"/> when the UTC year is 0001 through 9999.</returns>
        public static bool CanFormat(long canonicalUtc) =>
            canonicalUtc is >= MinUnixSeconds and <= MaxUnixSeconds;

        /// <summary>
        /// Writes <c>ddd, dd MMM yyyy HH:mm:ss +0000</c> for <paramref name="canonicalUtc"/>.
        /// </summary>
        /// <param name="canonicalUtc">Signed Unix seconds.</param>
        /// <param name="destination">Destination of at least 31 bytes.</param>
        /// <returns><see langword="true"/> when the Date was written.</returns>
        public static bool TryFormat(long canonicalUtc, Span<byte> destination)
        {
            if (!CanFormat(canonicalUtc) || destination.Length < OverviewDbLimits.CanonicalDateLength)
            {
                return false;
            }

            var utc = DateTimeOffset.FromUnixTimeSeconds(canonicalUtc).UtcDateTime;
            Span<char> chars = stackalloc char[32];
            if (!utc.TryFormat(chars, out var written, "ddd, dd MMM yyyy HH:mm:ss", CultureInfo.InvariantCulture))
            {
                return false;
            }

            const string suffix = " +0000";
            if (written + suffix.Length != OverviewDbLimits.CanonicalDateLength)
            {
                return false;
            }

            for (var i = 0; i < written; i++)
            {
                destination[i] = (byte)chars[i];
            }

            for (var i = 0; i < suffix.Length; i++)
            {
                destination[written + i] = (byte)suffix[i];
            }

            return true;
        }

        /// <summary>
        /// Returns whether <paramref name="date"/> is exactly the canonical form of <paramref name="canonicalUtc"/>.
        /// </summary>
        /// <param name="canonicalUtc">Signed Unix seconds.</param>
        /// <param name="date">Candidate Date octets.</param>
        /// <returns><see langword="true"/> when the octets match.</returns>
        public static bool Matches(long canonicalUtc, ReadOnlySpan<byte> date)
        {
            Span<byte> formatted = stackalloc byte[OverviewDbLimits.CanonicalDateLength];
            return date.Length == OverviewDbLimits.CanonicalDateLength
                && TryFormat(canonicalUtc, formatted)
                && date.SequenceEqual(formatted);
        }
    }
}

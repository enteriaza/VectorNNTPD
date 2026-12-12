using VectorNNTPD.Common.Articles;

namespace VectorNNTPD.StorageService.Storage.Hot
{
    /// <summary>
    /// Storage-key identity: fixed 32-byte BLAKE3-256 digest of a Message-ID value.
    /// </summary>
    /// <remarks>
    /// <para>
    /// BLAKE3-256 is the permanent hot-datastore key contract. Storage APIs accept only
    /// <see cref="HashedMessageId"/> — never a raw Message-ID string or command line.
    /// </para>
    /// <para>
    /// Hash input is the exact Message-ID value octets including <c>&lt;</c> and <c>&gt;</c>,
    /// with no trim, case-fold, or rewriting. The <c>Message-ID:</c> field name and the
    /// <c>TAKETHIS</c> verb are not hashed. This matches Common <see cref="ArticleId"/>.
    /// Canonical textual form is 64 lowercase hexadecimal characters (no separators).
    /// </para>
    /// </remarks>
    public readonly struct HashedMessageId : IEquatable<HashedMessageId>
    {
        /// <summary>BLAKE3-256 digest length in bytes.</summary>
        public const int Length = ArticleId.Length;

        /// <summary>Lowercase hexadecimal encoding length (<see cref="Length"/> × 2).</summary>
        public const int HexLength = ArticleId.HexLength;

        /// <summary>Underlying Common article digest (identical 32-byte BLAKE3 contract).</summary>
        private readonly ArticleId _id;

        /// <summary>Wraps an existing <see cref="ArticleId"/> without re-hashing.</summary>
        /// <param name="id">Digest already computed under the Common article-id contract.</param>
        private HashedMessageId(ArticleId id) => _id = id;

        /// <summary>
        /// Hashes Message-ID value octets (including angle brackets) with BLAKE3-256.
        /// </summary>
        /// <param name="messageIdValue">Exact msg-id bytes; must already include <c>&lt;…&gt;</c>.</param>
        /// <returns>Storage key for the given Message-ID value.</returns>
        public static HashedMessageId FromMessageId(ReadOnlySpan<byte> messageIdValue) =>
            new(ArticleId.FromMessageId(messageIdValue));

        /// <summary>Wraps an existing 32-byte BLAKE3 digest.</summary>
        /// <param name="digest">Exactly <see cref="Length"/> digest bytes.</param>
        /// <returns>Storage key for the digest.</returns>
        public static HashedMessageId FromDigest(ReadOnlySpan<byte> digest) =>
            new(ArticleId.FromSpan(digest));

        /// <summary>
        /// Wraps an existing <see cref="ArticleId"/> (identical 32-byte BLAKE3 digest contract).
        /// </summary>
        /// <param name="articleId">Common article identity.</param>
        /// <returns>Equivalent storage key.</returns>
        public static HashedMessageId FromArticleId(ArticleId articleId) => new(articleId);

        /// <summary>Parses the canonical 64-character lowercase hex representation.</summary>
        /// <param name="hex">Candidate hex text.</param>
        /// <param name="id">Parsed key when the method returns <see langword="true"/>.</param>
        /// <returns><see langword="true"/> when <paramref name="hex"/> is valid lowercase hex.</returns>
        public static bool TryParse(ReadOnlySpan<char> hex, out HashedMessageId id)
        {
            if (!ArticleId.TryParseLowerHex(hex, out var articleId))
            {
                id = default;
                return false;
            }

            id = new HashedMessageId(articleId);
            return true;
        }

        /// <summary>Parses the canonical lowercase hex representation.</summary>
        /// <param name="hex">Candidate hex text.</param>
        /// <returns>Parsed storage key.</returns>
        /// <exception cref="FormatException">Thrown when <paramref name="hex"/> is invalid.</exception>
        public static HashedMessageId Parse(ReadOnlySpan<char> hex) =>
            new(ArticleId.ParseLowerHex(hex));

        /// <summary>Copies the 32-byte digest into <paramref name="destination"/>.</summary>
        /// <param name="destination">Destination span; must be at least <see cref="Length"/> bytes.</param>
        public void CopyTo(Span<byte> destination) => _id.CopyTo(destination);

        /// <summary>Returns the digest as a 32-byte array.</summary>
        /// <returns>Newly allocated digest copy.</returns>
        public byte[] ToByteArray()
        {
            var bytes = new byte[Length];
            CopyTo(bytes);
            return bytes;
        }

        /// <summary>Canonical lowercase hexadecimal (64 characters).</summary>
        /// <returns>64-character lowercase hex string.</returns>
        public string ToLowerHexString()
        {
            // Prefer the stack-based formatter; ArticleId.ToLowerHexString uses Convert.ToHexString + ToLowerInvariant.
            Span<char> hex = stackalloc char[HexLength];
            TryFormatHex(hex);
            return new string(hex);
        }

        /// <summary>
        /// Writes the 64 lowercase hex characters into <paramref name="destination"/>.
        /// </summary>
        /// <param name="destination">Destination span; must be at least <see cref="HexLength"/> characters.</param>
        /// <returns>Number of characters written (<see cref="HexLength"/>).</returns>
        /// <exception cref="ArgumentException">
        /// Thrown when <paramref name="destination"/> is shorter than <see cref="HexLength"/>.
        /// </exception>
        public int TryFormatHex(Span<char> destination)
        {
            if (destination.Length < HexLength)
            {
                throw new ArgumentException("Destination is shorter than the hex encoding.", nameof(destination));
            }

            Span<byte> digest = stackalloc byte[Length];
            CopyTo(digest);
            for (var i = 0; i < Length; i++)
            {
                var b = digest[i];
                destination[i * 2] = ToHexNibble(b >> 4);
                destination[(i * 2) + 1] = ToHexNibble(b & 0xF);
            }

            return HexLength;
        }

        /// <inheritdoc />
        public bool Equals(HashedMessageId other) => _id.Equals(other._id);

        /// <inheritdoc />
        public override bool Equals(object? obj) => obj is HashedMessageId other && Equals(other);

        /// <inheritdoc />
        public override int GetHashCode() => _id.GetHashCode();

        /// <inheritdoc />
        public override string ToString() => ToLowerHexString();

        /// <summary>Equality operator.</summary>
        /// <param name="left">Left operand.</param>
        /// <param name="right">Right operand.</param>
        /// <returns><see langword="true"/> when both digests are identical.</returns>
        public static bool operator ==(HashedMessageId left, HashedMessageId right) => left.Equals(right);

        /// <summary>Inequality operator.</summary>
        /// <param name="left">Left operand.</param>
        /// <param name="right">Right operand.</param>
        /// <returns><see langword="true"/> when digests differ.</returns>
        public static bool operator !=(HashedMessageId left, HashedMessageId right) => !left.Equals(right);

        /// <summary>Maps a 0–15 nibble to a lowercase hex character.</summary>
        /// <param name="value">Nibble value.</param>
        /// <returns>Lowercase hex digit.</returns>
        private static char ToHexNibble(int value) =>
            (char)(value < 10 ? ('0' + value) : ('a' + (value - 10)));
    }
}

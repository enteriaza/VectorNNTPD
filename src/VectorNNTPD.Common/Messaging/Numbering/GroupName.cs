using System.Text;

namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>
    /// Exact UTF-8 newsgroup identity. Comparison uses the original octets and never
    /// applies Unicode normalisation, accent folding, or case folding.
    /// </summary>
    internal static class GroupName
    {
        /// <summary>Strict UTF-8 decoder that rejects invalid byte sequences.</summary>
        private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

        /// <summary>Validates one group token as strict UTF-8 of 1 through 255 octets.</summary>
        /// <param name="octets">Candidate group octets.</param>
        /// <param name="error">Empty on success; otherwise a length or encoding reason.</param>
        /// <returns>
        /// <see langword="true"/> when the token is 1 through 255 octets of strict UTF-8;
        /// otherwise <see langword="false"/>. Invalid sequences are reported through <paramref name="error"/>
        /// rather than thrown.
        /// </returns>
        internal static bool TryValidate(ReadOnlySpan<byte> octets, out string error)
        {
            error = string.Empty;
            if (octets.Length is < NumberingLimits.MinGroupOctets or > NumberingLimits.MaxGroupOctets)
            {
                error = "Newsgroup length is outside the 1-255 UTF-8 octet contract.";
                return false;
            }

            try
            {
                _ = StrictUtf8.GetCharCount(octets);
            }
            catch (DecoderFallbackException)
            {
                error = "Newsgroup octets are not strict UTF-8.";
                return false;
            }

            return true;
        }

        /// <summary>Returns whether two group tokens are identical octets.</summary>
        /// <param name="left">Left group octets.</param>
        /// <param name="right">Right group octets.</param>
        /// <returns>
        /// <see langword="true"/> only when the spans are the same length and every octet matches.
        /// Case differences and composed versus decomposed accents are unequal.
        /// </returns>
        internal static bool Equals(ReadOnlySpan<byte> left, ReadOnlySpan<byte> right) => left.SequenceEqual(right);

        /// <summary>Creates an ordinal key for in-memory maps.</summary>
        /// <param name="octets">Exact group octets. The key stores a copy so the caller may reuse the source span.</param>
        /// <returns>A key whose equality is exact-octet comparison of the copied bytes.</returns>
        internal static GroupNameKey Key(ReadOnlySpan<byte> octets) => new(octets.ToArray());
    }

    /// <summary>Byte-ordinal newsgroup identity key.</summary>
    internal sealed class GroupNameKey : IEquatable<GroupNameKey>
    {
        /// <summary>Precomputed ordinal hash of <see cref="Octets"/>.</summary>
        private readonly int _hash;

        /// <summary>Creates a key from exact UTF-8 octets.</summary>
        /// <param name="octets">Exact group octets. The array is stored without copying; the caller must not mutate it afterwards.</param>
        /// <exception cref="ArgumentNullException"><paramref name="octets"/> is <see langword="null"/>.</exception>
        internal GroupNameKey(byte[] octets)
        {
            ArgumentNullException.ThrowIfNull(octets);
            Octets = octets;
            _hash = ComputeHash(octets);
        }

        /// <summary>Gets the exact UTF-8 octets.</summary>
        /// <value>The stored group octets. Equality and hashing use these bytes without case or Unicode folding.</value>
        internal byte[] Octets { get; }

        /// <summary>Compares keys by exact stored octets.</summary>
        /// <param name="other">The other key, or <see langword="null"/>.</param>
        /// <returns><see langword="true"/> when <paramref name="other"/> is non-null and the octets are identical.</returns>
        public bool Equals(GroupNameKey? other) => other is not null && Octets.AsSpan().SequenceEqual(other.Octets);

        /// <inheritdoc />
        public override bool Equals(object? obj) => obj is GroupNameKey other && Equals(other);

        /// <inheritdoc />
        public override int GetHashCode() => _hash;

        /// <summary>Hashes exact group octets.</summary>
        /// <param name="octets">Group octets to hash.</param>
        /// <returns>The hash code stored on the key.</returns>
        private static int ComputeHash(ReadOnlySpan<byte> octets)
        {
            var hash = new HashCode();
            hash.AddBytes(octets);
            return hash.ToHashCode();
        }
    }

    /// <summary>Ordinal comparer for <see cref="GroupNameKey"/>.</summary>
    internal sealed class GroupNameKeyComparer : IEqualityComparer<GroupNameKey>
    {
        /// <summary>Shared comparer instance.</summary>
        internal static GroupNameKeyComparer Instance { get; } = new();

        /// <summary>Compares two keys by exact octets. Two null references are equal.</summary>
        /// <param name="x">Left key.</param>
        /// <param name="y">Right key.</param>
        /// <returns><see langword="true"/> when both keys are the same reference or both hold identical octets.</returns>
        public bool Equals(GroupNameKey? x, GroupNameKey? y)
        {
            if (ReferenceEquals(x, y))
            {
                return true;
            }

            return x is not null && y is not null && x.Equals(y);
        }

        /// <summary>Returns the precomputed hash of a non-null key.</summary>
        /// <param name="obj">The key to hash.</param>
        /// <returns>The key's hash code.</returns>
        public int GetHashCode(GroupNameKey obj) => obj.GetHashCode();
    }
}

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Exact octet comparer for Message-ID and newsgroup dictionary keys.
    /// </summary>
    /// <remarks>
    /// Comparison is ordinal and case-sensitive. Alternate lookup accepts <see cref="ReadOnlySpan{T}"/>
    /// so lookup does not need to allocate a temporary key.
    /// </remarks>
    internal sealed class ByteArrayComparer : IEqualityComparer<byte[]>, IAlternateEqualityComparer<ReadOnlySpan<byte>, byte[]>
    {
        /// <summary>Shared comparer instance.</summary>
        internal static ByteArrayComparer Instance { get; } = new();

        /// <inheritdoc />
        public bool Equals(byte[]? x, byte[]? y)
        {
            if (ReferenceEquals(x, y))
            {
                return true;
            }

            return x is not null && y is not null && x.AsSpan().SequenceEqual(y);
        }

        /// <inheritdoc />
        public int GetHashCode(byte[] obj) => GetHashCode(obj.AsSpan());

        /// <inheritdoc />
        public bool Equals(ReadOnlySpan<byte> alternate, byte[] other) => other.AsSpan().SequenceEqual(alternate);

        /// <inheritdoc />
        public int GetHashCode(ReadOnlySpan<byte> alternate)
        {
            var hash = new HashCode();
            hash.AddBytes(alternate);
            return hash.ToHashCode();
        }

        /// <inheritdoc />
        public byte[] Create(ReadOnlySpan<byte> alternate) => alternate.ToArray();
    }

    /// <summary>Membership identity key: exact Message-ID octets plus canonical newsgroup octets.</summary>
    internal readonly struct MembershipIdentity : IEquatable<MembershipIdentity>
    {
        /// <summary>Creates an identity from interned or copied octets.</summary>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <param name="newsgroup">Canonical newsgroup octets.</param>
        internal MembershipIdentity(byte[] messageId, byte[] newsgroup)
        {
            MessageId = messageId;
            Newsgroup = newsgroup;
        }

        /// <summary>Exact Message-ID octets.</summary>
        internal byte[] MessageId { get; }

        /// <summary>Canonical newsgroup octets.</summary>
        internal byte[] Newsgroup { get; }

        /// <inheritdoc />
        public bool Equals(MembershipIdentity other) =>
            MessageId.AsSpan().SequenceEqual(other.MessageId) && Newsgroup.AsSpan().SequenceEqual(other.Newsgroup);

        /// <inheritdoc />
        public override bool Equals(object? obj) => obj is MembershipIdentity other && Equals(other);

        /// <inheritdoc />
        public override int GetHashCode()
        {
            var hash = new HashCode();
            hash.AddBytes(MessageId);
            hash.AddBytes(Newsgroup);
            return hash.ToHashCode();
        }
    }
}

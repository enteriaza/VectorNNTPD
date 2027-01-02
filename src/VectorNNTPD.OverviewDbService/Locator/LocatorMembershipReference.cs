namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// One independent locator membership reference.
    /// </summary>
    /// <remarks>
    /// Membership identity is <c>(canonical newsgroup, exact Message-ID octets)</c>.
    /// Article numbers remain unsigned 64-bit values.
    /// Identity arrays are copied on construction and again on each property read so callers cannot mutate stored octets.
    /// </remarks>
    public sealed class LocatorMembershipReference : IEquatable<LocatorMembershipReference>
    {
        private readonly byte[] _messageId;
        private readonly byte[] _newsgroup;

        /// <summary>Creates a membership reference with copied identity octets.</summary>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <param name="newsgroup">Canonical newsgroup octets.</param>
        /// <param name="partitionId">Stable partition identity.</param>
        /// <param name="articleNumber">Unsigned 64-bit article number.</param>
        public LocatorMembershipReference(ReadOnlySpan<byte> messageId, ReadOnlySpan<byte> newsgroup, ulong partitionId, ulong articleNumber)
        {
            _messageId = messageId.ToArray();
            _newsgroup = newsgroup.ToArray();
            PartitionId = partitionId;
            ArticleNumber = articleNumber;
        }

        /// <summary>Exact Message-ID octets, including angle brackets. Each read returns a copy.</summary>
        public byte[] MessageId => _messageId.ToArray();

        /// <summary>Canonical newsgroup octets. Each read returns a copy.</summary>
        public byte[] Newsgroup => _newsgroup.ToArray();

        /// <summary>Stable partition identity that holds the membership.</summary>
        public ulong PartitionId { get; }

        /// <summary>Unsigned 64-bit article number.</summary>
        public ulong ArticleNumber { get; }

        /// <summary>Exact Message-ID octets without allocating a caller-visible copy.</summary>
        internal ReadOnlySpan<byte> MessageIdSpan => _messageId;

        /// <summary>Canonical newsgroup octets without allocating a caller-visible copy.</summary>
        internal ReadOnlySpan<byte> NewsgroupSpan => _newsgroup;

        /// <summary>Exact Message-ID octets retained by this instance.</summary>
        internal byte[] MessageIdBytes => _messageId;

        /// <summary>Canonical newsgroup octets retained by this instance.</summary>
        internal byte[] NewsgroupBytes => _newsgroup;

        /// <inheritdoc />
        public bool Equals(LocatorMembershipReference? other) =>
            other is not null
            && PartitionId == other.PartitionId
            && ArticleNumber == other.ArticleNumber
            && _messageId.AsSpan().SequenceEqual(other._messageId)
            && _newsgroup.AsSpan().SequenceEqual(other._newsgroup);

        /// <inheritdoc />
        public override bool Equals(object? obj) => Equals(obj as LocatorMembershipReference);

        /// <inheritdoc />
        public override int GetHashCode()
        {
            var hash = new HashCode();
            hash.AddBytes(_messageId);
            hash.AddBytes(_newsgroup);
            hash.Add(PartitionId);
            hash.Add(ArticleNumber);
            return hash.ToHashCode();
        }

        /// <summary>
        /// Returns whether this reference has the same membership identity as <paramref name="other"/>.
        /// </summary>
        /// <param name="other">Candidate reference.</param>
        /// <returns><see langword="true"/> when Message-ID and newsgroup octets match exactly.</returns>
        public bool HasSameIdentity(LocatorMembershipReference other) =>
            _messageId.AsSpan().SequenceEqual(other._messageId) && _newsgroup.AsSpan().SequenceEqual(other._newsgroup);

        /// <summary>Creates an independent copy of this reference.</summary>
        /// <returns>A reference whose identity arrays are independent of this instance.</returns>
        internal LocatorMembershipReference Clone() =>
            new(_messageId, _newsgroup, PartitionId, ArticleNumber);
    }
}

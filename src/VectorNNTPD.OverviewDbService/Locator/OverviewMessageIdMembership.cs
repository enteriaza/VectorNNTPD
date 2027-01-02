namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// One verified group-less membership.
    /// </summary>
    /// <remarks>
    /// Identity is the canonical newsgroup octets plus the exact Message-ID octets.
    /// Article numbers are partition-local unsigned 64-bit values and are not globally unique.
    /// Server, generation, and query endpoint are live catalogue observations, not a cached placement authority.
    /// </remarks>
    public sealed class OverviewMessageIdMembership
    {
        private readonly byte[] _messageId;
        private readonly byte[] _newsgroup;

        /// <summary>Creates a verified membership with copied identity octets.</summary>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <param name="newsgroup">Canonical newsgroup octets.</param>
        /// <param name="partitionId">Stable partition identity.</param>
        /// <param name="articleNumber">Unsigned 64-bit article number.</param>
        /// <param name="serverId">Live partition owner observed during verification.</param>
        /// <param name="generation">Live partition generation observed during verification.</param>
        /// <param name="queryEndpoint">Live partition query endpoint observed during verification.</param>
        public OverviewMessageIdMembership(
            ReadOnlySpan<byte> messageId,
            ReadOnlySpan<byte> newsgroup,
            ulong partitionId,
            ulong articleNumber,
            int serverId,
            ulong generation,
            string queryEndpoint)
        {
            _messageId = messageId.ToArray();
            _newsgroup = newsgroup.ToArray();
            PartitionId = partitionId;
            ArticleNumber = articleNumber;
            ServerId = serverId;
            Generation = generation;
            QueryEndpoint = queryEndpoint ?? string.Empty;
        }

        /// <summary>Exact Message-ID octets. Each read returns a copy.</summary>
        public byte[] MessageId => _messageId.ToArray();

        /// <summary>Canonical newsgroup octets. Each read returns a copy.</summary>
        public byte[] Newsgroup => _newsgroup.ToArray();

        /// <summary>Stable partition identity that holds the membership.</summary>
        public ulong PartitionId { get; }

        /// <summary>Unsigned 64-bit article number assigned by the partition.</summary>
        public ulong ArticleNumber { get; }

        /// <summary>Live partition owner observed during verification.</summary>
        public int ServerId { get; }

        /// <summary>Live partition generation observed during verification.</summary>
        public ulong Generation { get; }

        /// <summary>Live partition query endpoint observed during verification.</summary>
        public string QueryEndpoint { get; }

        /// <summary>Exact Message-ID octets without allocating a caller-visible copy.</summary>
        internal ReadOnlySpan<byte> MessageIdSpan => _messageId;

        /// <summary>Canonical newsgroup octets without allocating a caller-visible copy.</summary>
        internal ReadOnlySpan<byte> NewsgroupSpan => _newsgroup;
    }
}

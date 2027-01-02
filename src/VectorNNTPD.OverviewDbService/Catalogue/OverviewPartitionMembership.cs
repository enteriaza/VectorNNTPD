namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>
    /// One authoritative partition membership used as rebuild source data.
    /// </summary>
    /// <remarks>
    /// Identity is the canonical newsgroup and exact Message-ID octets. The article number is the
    /// original unsigned 64-bit assignment. Producer identity is not part of the locator reference.
    /// </remarks>
    public sealed class OverviewPartitionMembership
    {
        /// <summary>Canonical newsgroup octets.</summary>
        public required byte[] Newsgroup { get; init; }

        /// <summary>Exact Message-ID octets.</summary>
        public required byte[] MessageId { get; init; }

        /// <summary>Unsigned 64-bit article number assigned by this partition.</summary>
        public required ulong ArticleNumber { get; init; }
    }
}

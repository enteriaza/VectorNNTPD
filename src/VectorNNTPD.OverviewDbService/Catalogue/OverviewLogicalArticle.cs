namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>
    /// One canonical logical article submitted for multi-group membership publication.
    /// </summary>
    /// <remarks>
    /// The article body is not present. Storage retains one body object addressed by
    /// <see cref="MessageId"/>. OverviewDB stores one membership per target newsgroup.
    /// Canonical overview fields are computed once and copied onto every membership.
    /// </remarks>
    public sealed class OverviewLogicalArticle
    {
        /// <summary>Exact Message-ID octets. Case is preserved.</summary>
        public required byte[] MessageId { get; init; }

        /// <summary>Target newsgroup names. Fan-out canonicalises and deduplicates them.</summary>
        public required byte[][] Newsgroups { get; init; }

        /// <summary>Overview Subject octets.</summary>
        public required byte[] Subject { get; init; }

        /// <summary>Overview From octets.</summary>
        public required byte[] From { get; init; }

        /// <summary>Overview References octets.</summary>
        public required byte[] References { get; init; }

        /// <summary>Signed UTC Unix seconds for the canonical Date.</summary>
        public required long CanonicalUtc { get; init; }

        /// <summary>Overview <c>:bytes</c>.</summary>
        public required uint Bytes { get; init; }

        /// <summary>Overview <c>:lines</c>.</summary>
        public required uint Lines { get; init; }

        /// <summary>
        /// NumberingService article numbers, one per canonical newsgroup after fan-out deduplication.
        /// Empty is invalid for a new membership.
        /// </summary>
        public ulong[] ArticleNumbers { get; init; } = [];
    }
}

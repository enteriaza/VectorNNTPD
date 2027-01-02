namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Canonical overview fields produced from one CanonicalV1 article before protobuf encoding.
    /// </summary>
    internal sealed class OverviewCanonicalArticle
    {
        /// <summary>BLAKE3 of <see cref="MessageId"/>.</summary>
        public required byte[] ArticleId { get; init; }

        /// <summary>Unfolded Message-ID octets. Case is preserved.</summary>
        public required byte[] MessageId { get; init; }

        /// <summary>Lowercase canonical newsgroup names in header order.</summary>
        public required byte[][] Newsgroups { get; init; }

        /// <summary>Unfolded Subject octets with HTAB replaced by SP.</summary>
        public required byte[] Subject { get; init; }

        /// <summary>Unfolded From octets with HTAB replaced by SP.</summary>
        public required byte[] From { get; init; }

        /// <summary>Canonical 31-byte UTC Date octets.</summary>
        public required byte[] Date { get; init; }

        /// <summary>Unfolded References octets with HTAB replaced by SP.</summary>
        public required byte[] References { get; init; }

        /// <summary>Overview <c>:bytes</c>.</summary>
        public required uint Bytes { get; init; }

        /// <summary>Overview <c>:lines</c>.</summary>
        public required uint Lines { get; init; }
    }
}

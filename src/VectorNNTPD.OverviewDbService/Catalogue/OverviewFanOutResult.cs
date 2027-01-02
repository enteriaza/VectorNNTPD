namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>
    /// Result of publishing one logical article as independent newsgroup memberships.
    /// </summary>
    /// <remarks>
    /// Publication is not atomic across partitions. <see cref="AllMembershipsDurable"/> is true
    /// only when every requested membership is durable or already present. A partial result is
    /// observable and retryable. Acknowledgement of the logical publication requires
    /// <see cref="AllMembershipsDurable"/>.
    /// </remarks>
    public sealed class OverviewFanOutResult
    {
        /// <summary>Exact Message-ID octets of the logical article.</summary>
        public required byte[] MessageId { get; init; }

        /// <summary>Per-newsgroup membership outcomes in canonical name order.</summary>
        public required OverviewMembershipResult[] Memberships { get; init; }

        /// <summary>
        /// True when every requested membership is durable or already present.
        /// This is the logical publication acknowledgement boundary.
        /// </summary>
        public bool AllMembershipsDurable { get; init; }
    }
}

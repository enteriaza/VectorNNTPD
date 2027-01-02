namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>Result of publishing one logical article into one newsgroup.</summary>
    public sealed class OverviewMembershipResult
    {
        /// <summary>Canonical newsgroup name octets.</summary>
        public required byte[] Newsgroup { get; init; }

        /// <summary>Catalogue newsgroup identity, or zero when resolution failed.</summary>
        public ulong NewsgroupId { get; init; }

        /// <summary>Writable tail partition identity, or zero when resolution failed.</summary>
        public ulong PartitionId { get; init; }

        /// <summary>Owner server identity, or zero when resolution failed.</summary>
        public int ServerId { get; init; }

        /// <summary>Ownership generation observed for this membership, or zero when resolution failed.</summary>
        public ulong Generation { get; init; }

        /// <summary>Assigned article number, or zero when the membership is not durable.</summary>
        public ulong ArticleNumber { get; init; }

        /// <summary>Producer sequence used or observed for this membership, or zero when none was assigned.</summary>
        public ulong ProducerSeq { get; init; }

        /// <summary>Publication state after this attempt.</summary>
        public OverviewMembershipState State { get; init; }

        /// <summary>Failure reason when <see cref="State"/> is <see cref="OverviewMembershipState.Failed"/>.</summary>
        public string? FailureReason { get; init; }
    }
}

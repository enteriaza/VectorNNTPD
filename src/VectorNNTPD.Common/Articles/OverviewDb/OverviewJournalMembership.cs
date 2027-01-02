namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>One durable membership of a frozen logical article.</summary>
    internal sealed class OverviewJournalMembership
    {
        /// <summary>Creates a membership snapshot recovered or updated by the journal.</summary>
        public OverviewJournalMembership(
            ulong logicalSeq,
            byte[] newsgroup,
            ulong newsgroupId,
            ulong partitionId,
            int serverId,
            ulong generation,
            ulong articleNumber,
            ulong producerSeq,
            OverviewJournalMembershipState state,
            int retryCount,
            string? lastFailure)
        {
            LogicalSeq = logicalSeq;
            Newsgroup = newsgroup;
            NewsgroupId = newsgroupId;
            PartitionId = partitionId;
            ServerId = serverId;
            Generation = generation;
            ArticleNumber = articleNumber;
            ProducerSeq = producerSeq;
            State = state;
            RetryCount = retryCount;
            LastFailure = lastFailure;
        }

        /// <summary>Logical article sequence that owns this membership.</summary>
        public ulong LogicalSeq { get; }

        /// <summary>Canonical frozen newsgroup name octets.</summary>
        public byte[] Newsgroup { get; }

        /// <summary>Catalogue newsgroup identity, or zero before resolution.</summary>
        public ulong NewsgroupId { get; }

        /// <summary>Frozen partition identity, or zero before resolution.</summary>
        public ulong PartitionId { get; }

        /// <summary>Frozen owner server identity, or zero before resolution.</summary>
        public int ServerId { get; }

        /// <summary>Frozen partition generation, or zero before resolution.</summary>
        public ulong Generation { get; }

        /// <summary>Assigned article number, or zero when still unknown.</summary>
        public ulong ArticleNumber { get; }

        /// <summary>Frozen partition producer sequence, or zero before assignment.</summary>
        public ulong ProducerSeq { get; }

        /// <summary>Current durable publication state.</summary>
        public OverviewJournalMembershipState State { get; }

        /// <summary>Number of failed or ambiguous publication attempts.</summary>
        public int RetryCount { get; }

        /// <summary>Last recorded failure reason. Article bodies are never stored here.</summary>
        public string? LastFailure { get; }

        /// <summary>True when the membership is durable or already present.</summary>
        public bool IsComplete => State == OverviewJournalMembershipState.Committed;

        /// <summary>Copies this membership with selected fields replaced.</summary>
        public OverviewJournalMembership With(
            ulong? newsgroupId = null,
            ulong? partitionId = null,
            int? serverId = null,
            ulong? generation = null,
            ulong? articleNumber = null,
            ulong? producerSeq = null,
            OverviewJournalMembershipState? state = null,
            int? retryCount = null,
            string? lastFailure = null) =>
            new(
                LogicalSeq,
                Newsgroup,
                newsgroupId ?? NewsgroupId,
                partitionId ?? PartitionId,
                serverId ?? ServerId,
                generation ?? Generation,
                articleNumber ?? ArticleNumber,
                producerSeq ?? ProducerSeq,
                state ?? State,
                retryCount ?? RetryCount,
                lastFailure ?? LastFailure);
    }
}

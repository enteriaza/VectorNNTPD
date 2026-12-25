namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Publisher-facing OverviewDB membership operations required to freeze, publish, and reconcile.
    /// </summary>
    /// <remarks>
    /// The production implementation routes each membership to the catalogue-recorded owner.
    /// A lost response must not be treated as failure or as absence: callers reconcile by
    /// <c>(newsgroup, Message-ID)</c> and ingest only after confirmed absence.
    /// </remarks>
    internal interface IOverviewDbMembershipSink
    {
        /// <summary>Resolves the current writable tail for one canonical newsgroup from the live catalogue.</summary>
        /// <param name="newsgroup">Canonical newsgroup name octets.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The live tail identity and generation.</returns>
        Task<OverviewMembershipTarget> ResolveTargetAsync(byte[] newsgroup, CancellationToken cancellationToken = default);

        /// <summary>
        /// Records a producer sequence as assigned on the partition before the journal freeze.
        /// </summary>
        /// <param name="partitionId">Frozen partition identity.</param>
        /// <param name="producerId">Stable producer identity.</param>
        /// <param name="producerSeq">Sequence the journal is about to freeze.</param>
        /// <param name="generation">Frozen generation.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The durable assigned sequence, which must match <paramref name="producerSeq"/>.</returns>
        Task<ulong> AssignProducerSequenceAsync(
            ulong partitionId,
            ulong producerId,
            ulong producerSeq,
            ulong generation,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Assigns a contiguous producer-sequence range. The default implementation assigns one sequence at a time.
        /// </summary>
        /// <param name="partitionId">Frozen partition identity.</param>
        /// <param name="producerId">Stable producer identity.</param>
        /// <param name="firstProducerSeq">First sequence in the contiguous range.</param>
        /// <param name="lastProducerSeq">Last sequence in the contiguous range.</param>
        /// <param name="generation">Frozen generation.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The durable last-assigned sequence after the operation.</returns>
        async Task<ulong> AssignProducerSequenceRangeAsync(
            ulong partitionId,
            ulong producerId,
            ulong firstProducerSeq,
            ulong lastProducerSeq,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            ulong assigned = 0;
            for (var seq = firstProducerSeq; seq <= lastProducerSeq; seq++)
            {
                assigned = await AssignProducerSequenceAsync(partitionId, producerId, seq, generation, cancellationToken)
                    .ConfigureAwait(false);
            }

            return assigned;
        }

        /// <summary>Looks up an existing membership by exact newsgroup and Message-ID octets.</summary>
        /// <param name="newsgroup">Canonical newsgroup name octets.</param>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <param name="partitionId">Frozen partition identity, or zero to use the live tail.</param>
        /// <param name="generation">Frozen generation, or zero before assignment.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A result that distinguishes presence, confirmed absence, and fail-closed unavailability.</returns>
        Task<OverviewMembershipLookupResult> TryGetMembershipAsync(
            byte[] newsgroup,
            byte[] messageId,
            ulong partitionId = 0,
            ulong generation = 0,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Publishes one membership using a previously frozen assignment.
        /// </summary>
        /// <param name="request">Frozen membership publication request.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The durable publication outcome. Transport acceptance is not durable success.</returns>
        Task<OverviewMembershipPublishOutcome> PublishFrozenAsync(
            OverviewMembershipPublishRequest request,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Looks up several memberships on one frozen partition. The default implementation looks up one record at a time.
        /// </summary>
        /// <param name="newsgroups">Canonical newsgroup name octets.</param>
        /// <param name="messageIds">Exact Message-ID octets.</param>
        /// <param name="partitionId">Frozen partition identity.</param>
        /// <param name="generation">Frozen generation.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>One lookup result per membership.</returns>
        async Task<OverviewMembershipLookupResult[]> TryGetMembershipBatchAsync(
            byte[][] newsgroups,
            byte[][] messageIds,
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(newsgroups);
            ArgumentNullException.ThrowIfNull(messageIds);
            var results = new OverviewMembershipLookupResult[newsgroups.Length];
            for (var i = 0; i < newsgroups.Length; i++)
            {
                results[i] = await TryGetMembershipAsync(
                        newsgroups[i],
                        messageIds[i],
                        partitionId,
                        generation,
                        cancellationToken)
                    .ConfigureAwait(false);
            }

            return results;
        }

        /// <summary>
        /// Publishes a frozen membership window. The default implementation publishes one record at a time.
        /// </summary>
        /// <param name="requests">Frozen membership requests that share one partition owner.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>One durable outcome per request. Transport acceptance is not durable success.</returns>
        async Task<OverviewMembershipPublishOutcome[]> PublishFrozenBatchAsync(
            OverviewMembershipPublishRequest[] requests,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(requests);
            var outcomes = new OverviewMembershipPublishOutcome[requests.Length];
            for (var i = 0; i < requests.Length; i++)
            {
                outcomes[i] = await PublishFrozenAsync(requests[i], cancellationToken).ConfigureAwait(false);
            }

            return outcomes;
        }
    }

    /// <summary>Live writable-tail identity used to freeze a membership.</summary>
    internal sealed class OverviewMembershipTarget
    {
        /// <summary>Catalogue newsgroup identity.</summary>
        public required ulong NewsgroupId { get; init; }

        /// <summary>Writable tail partition identity.</summary>
        public required ulong PartitionId { get; init; }

        /// <summary>Owner server identity.</summary>
        public required int ServerId { get; init; }

        /// <summary>Live ownership generation.</summary>
        public required ulong Generation { get; init; }
    }

    /// <summary>Durable OverviewDB membership identity recovered by lookup.</summary>
    internal sealed class OverviewMembershipLookup
    {
        /// <summary>Partition that stores the membership.</summary>
        public required ulong PartitionId { get; init; }

        /// <summary>Assigned article number.</summary>
        public required ulong ArticleNumber { get; init; }

        /// <summary>Original producer identity recorded with the membership, or zero when unknown.</summary>
        public ulong ProducerId { get; init; }

        /// <summary>Original producer sequence recorded with the membership, or zero when unknown.</summary>
        public ulong ProducerSeq { get; init; }
    }

    /// <summary>Frozen membership publication request.</summary>
    internal sealed class OverviewMembershipPublishRequest
    {
        /// <summary>Canonical overview payload without a body.</summary>
        public required OverviewArticleV1 Article { get; init; }

        /// <summary>Canonical newsgroup name octets.</summary>
        public required byte[] Newsgroup { get; init; }

        /// <summary>Stable producer identity.</summary>
        public required ulong ProducerId { get; init; }

        /// <summary>Frozen partition producer sequence.</summary>
        public required ulong ProducerSeq { get; init; }

        /// <summary>Frozen partition identity.</summary>
        public required ulong PartitionId { get; init; }

        /// <summary>Frozen owner server identity.</summary>
        public required int ServerId { get; init; }

        /// <summary>Frozen generation.</summary>
        public required ulong Generation { get; init; }

        /// <summary>Authoritative NumberingService article number. Zero is invalid for a new membership.</summary>
        public ulong ArticleNumber { get; init; }
    }

    /// <summary>Outcome of one frozen membership publication attempt.</summary>
    internal sealed class OverviewMembershipPublishOutcome
    {
        /// <summary>Publication status. Transport acceptance is not durable success.</summary>
        public required OverviewMembershipPublishStatus Status { get; init; }

        /// <summary>True when the membership is durable or already present.</summary>
        public bool Durable =>
            Status is OverviewMembershipPublishStatus.Durable or OverviewMembershipPublishStatus.AlreadyPresent;

        /// <summary>Assigned article number when <see cref="Durable"/> is true.</summary>
        public ulong ArticleNumber { get; init; }

        /// <summary>Producer sequence observed for the membership, or zero when unknown.</summary>
        public ulong ProducerSeq { get; init; }

        /// <summary>Failure reason when the membership is not durable.</summary>
        public string? FailureReason { get; init; }

        /// <summary>True when the frozen generation no longer matches the live owner.</summary>
        public bool StaleGeneration => Status == OverviewMembershipPublishStatus.GenerationMismatch;
    }
}

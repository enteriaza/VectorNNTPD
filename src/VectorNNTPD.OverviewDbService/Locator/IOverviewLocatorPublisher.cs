namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Publishes one frozen membership reference to the live locator-shard owner.
    /// </summary>
    /// <remarks>
    /// Ownership and the advertised endpoint are read from the MySQL primary on every call.
    /// Catalogue unreadability fails closed. A previously known endpoint is never reused after catalogue failure.
    /// </remarks>
    internal interface IOverviewLocatorPublisher
    {
        /// <summary>
        /// Writes or confirms the frozen locator reference after a live ownership read.
        /// </summary>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <param name="newsgroup">Canonical newsgroup octets.</param>
        /// <param name="partitionId">Frozen partition identity.</param>
        /// <param name="articleNumber">Frozen article number.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A classified locator outcome. Durable success requires shard-fence confirmation.</returns>
        Task<OverviewLocatorPublishResult> UpsertConfirmAsync(
            ReadOnlyMemory<byte> messageId,
            ReadOnlyMemory<byte> newsgroup,
            ulong partitionId,
            ulong articleNumber,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Writes or confirms several locator references after live ownership reads.
        /// </summary>
        /// <param name="messageIds">Exact Message-ID octets, one per membership.</param>
        /// <param name="newsgroups">Canonical newsgroup octets, one per membership.</param>
        /// <param name="partitionIds">Frozen partition identities.</param>
        /// <param name="articleNumbers">Frozen article numbers.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>One classified outcome per membership.</returns>
        async Task<OverviewLocatorPublishResult[]> UpsertConfirmBatchAsync(
            ReadOnlyMemory<byte>[] messageIds,
            ReadOnlyMemory<byte>[] newsgroups,
            ulong[] partitionIds,
            ulong[] articleNumbers,
            CancellationToken cancellationToken = default)
        {
            var results = new OverviewLocatorPublishResult[messageIds.Length];
            for (var i = 0; i < messageIds.Length; i++)
            {
                results[i] = await UpsertConfirmAsync(
                        messageIds[i],
                        newsgroups[i],
                        partitionIds[i],
                        articleNumbers[i],
                        cancellationToken)
                    .ConfigureAwait(false);
            }

            return results;
        }
    }

    /// <summary>Classified locator publication outcome.</summary>
    internal sealed class OverviewLocatorPublishResult
    {
        /// <summary>Classified status.</summary>
        public required OverviewLocatorRpcStatus Status { get; init; }

        /// <summary>Target shard identity when known.</summary>
        public ulong ShardId { get; init; }

        /// <summary>Live generation when known.</summary>
        public ulong Generation { get; init; }

        /// <summary>Diagnostic reason. Empty on success.</summary>
        public string? FailureReason { get; init; }

        /// <summary>True only for durable insert or identical already-present confirmation.</summary>
        public bool Durable =>
            Status is OverviewLocatorRpcStatus.Durable or OverviewLocatorRpcStatus.AlreadyPresent;
    }
}

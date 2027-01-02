namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Production API that rebuilds one locally owned locator shard from authoritative partition memberships.
    /// </summary>
    /// <remarks>
    /// The locator is derived. Rebuild never invents memberships or article numbers.
    /// A shard becomes Open only after completeness, ownership, generation, durability, and catalogue publication succeed.
    /// Cancellation, interruption, and verification failure leave the shard unavailable.
    /// </remarks>
    public interface IOverviewLocatorRebuild
    {
        /// <summary>
        /// Rebuilds <paramref name="shardId"/> and returns the classified outcome.
        /// </summary>
        /// <param name="shardId">Physical locator shard identity.</param>
        /// <param name="cancellationToken">Cancellation token. Cancellation never publishes Open.</param>
        /// <returns>The completed, failed, cancelled, or indeterminate outcome.</returns>
        Task<OverviewLocatorRebuildResult> RebuildAsync(ulong shardId, CancellationToken cancellationToken = default);

        /// <summary>Returns a snapshot of the current or last attempt for <paramref name="shardId"/>.</summary>
        /// <param name="shardId">Physical locator shard identity.</param>
        /// <returns>Progress when an attempt is known; otherwise <see langword="null"/>.</returns>
        OverviewLocatorRebuildProgress? TryGetProgress(ulong shardId);

        /// <summary>Requests cancellation of an in-progress rebuild for <paramref name="shardId"/>.</summary>
        /// <param name="shardId">Physical locator shard identity.</param>
        /// <returns><see langword="true"/> when an in-progress attempt was signalled.</returns>
        bool TryCancel(ulong shardId);
    }
}

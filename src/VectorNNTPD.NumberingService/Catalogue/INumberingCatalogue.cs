namespace VectorNNTPD.NumberingService.Catalogue
{
    /// <summary>Durable catalogue, range reservation, watermark writes, and owner fencing.</summary>
    /// <remarks>
    /// Production hosting binds <see cref="NumberingCatalogue"/>. Isolated allocator tests bind
    /// <see cref="InMemoryNumberingCatalogue"/>. Reservation advances <c>reserved_high</c> and does not
    /// write <c>nntpgroups.count_high</c>. Availability writes may set <c>count_low = 0</c> and
    /// <c>count_high</c> from OverviewDB evidence. Owner generation is the fencing token for reservation
    /// and watermark writes.
    /// </remarks>
    internal interface INumberingCatalogue
    {
        /// <summary>Ensures allocator coordination state exists. Does not create <c>nntpgroups</c> rows.</summary>
        /// <param name="cancellationToken">Cancels schema verification and the subsequent known-group refresh.</param>
        /// <returns>A task that completes when allocator schema and the singleton owner row exist.</returns>
        Task EnsureSchemaAsync(CancellationToken cancellationToken);

        /// <summary>Takes exclusive ownership and increments owner generation.</summary>
        /// <param name="instanceId">Process instance identity stored with the lease.</param>
        /// <param name="lease">Requested lease duration.</param>
        /// <param name="cancellationToken">Cancels the ownership transaction.</param>
        /// <returns>The new owner lease, including the incremented generation.</returns>
        Task<OwnerLease> TakeOwnershipAsync(Guid instanceId, TimeSpan lease, CancellationToken cancellationToken);

        /// <summary>Renews the current owner lease. Returns false when generation no longer matches.</summary>
        /// <param name="lease">The lease previously returned by <see cref="TakeOwnershipAsync"/>.</param>
        /// <param name="duration">Renewed lease duration.</param>
        /// <param name="cancellationToken">Cancels the renewal update.</param>
        /// <returns><see langword="true"/> when instance identity and owner generation still match; otherwise <see langword="false"/>.</returns>
        Task<bool> TryRenewLeaseAsync(OwnerLease lease, TimeSpan duration, CancellationToken cancellationToken);

        /// <summary>Returns whether the process still holds <paramref name="lease"/>.</summary>
        /// <param name="lease">The lease to verify.</param>
        /// <param name="cancellationToken">Cancels the ownership read.</param>
        /// <returns>
        /// <see langword="true"/> when instance identity, owner generation, and an unexpired lease all match;
        /// otherwise <see langword="false"/>.
        /// </returns>
        Task<bool> HoldsOwnershipAsync(OwnerLease lease, CancellationToken cancellationToken);

        /// <summary>
        /// Expires the current owner lease when <paramref name="lease"/> still matches.
        /// Returns false when this process is no longer the owner.
        /// </summary>
        /// <param name="lease">The lease to release.</param>
        /// <param name="cancellationToken">Cancels the release update.</param>
        /// <returns><see langword="true"/> when the matching lease was expired; otherwise <see langword="false"/>.</returns>
        Task<bool> ReleaseOwnershipAsync(OwnerLease lease, CancellationToken cancellationToken);

        /// <summary>Loads known <c>nntpgroups</c> names into the in-memory catalogue cache.</summary>
        /// <param name="cancellationToken">Cancels the group-name read.</param>
        /// <returns>A task that completes when the in-memory known-group cache has been replaced.</returns>
        Task RefreshKnownGroupsAsync(CancellationToken cancellationToken);

        /// <summary>Returns whether the in-memory catalogue contains the exact group octets.</summary>
        /// <param name="groupOctets">Exact UTF-8 group octets. Comparison does not fold case or Unicode.</param>
        /// <returns><see langword="true"/> when the cached catalogue contains those exact octets.</returns>
        bool ContainsKnownGroup(ReadOnlySpan<byte> groupOctets);

        /// <summary>Loads every allocator row.</summary>
        /// <param name="cancellationToken">Cancels the checkpoint read.</param>
        /// <returns>Durable allocator checkpoints. <c>reserved_high</c> on each row is not <c>count_high</c>.</returns>
        Task<IReadOnlyList<AllocatorCheckpoint>> LoadAllCheckpointsAsync(CancellationToken cancellationToken);

        /// <summary>Loads allocator state for a group, or null when none exists.</summary>
        /// <param name="groupOctets">Exact UTF-8 group octets.</param>
        /// <param name="cancellationToken">Cancels the checkpoint read.</param>
        /// <returns>The durable checkpoint, or <see langword="null"/> when the group has never reserved a range.</returns>
        Task<AllocatorCheckpoint?> TryGetCheckpointAsync(ReadOnlyMemory<byte> groupOctets, CancellationToken cancellationToken);

        /// <summary>CAS-advances <c>reserved_high</c> for one group under the current owner fence.</summary>
        /// <param name="lease">The current owner lease. A mismatched generation fails the write.</param>
        /// <param name="groupOctets">Exact UTF-8 group octets. The group must already exist in <c>nntpgroups</c>.</param>
        /// <param name="groupHash">32-byte group hash stored with a first reservation.</param>
        /// <param name="rangeSize">Requested reservation size.</param>
        /// <param name="cancellationToken">Cancels the reservation transaction.</param>
        /// <returns>The checkpoint after <c>reserved_high</c> has advanced. This write does not update <c>count_high</c>.</returns>
        Task<AllocatorCheckpoint> ReserveRangeAsync(
            OwnerLease lease,
            ReadOnlyMemory<byte> groupOctets,
            ReadOnlyMemory<byte> groupHash,
            ulong rangeSize,
            CancellationToken cancellationToken);

        /// <summary>Reserves ranges for multiple groups in one fenced reservation transaction.</summary>
        /// <param name="lease">The current owner lease. The fence is checked once for the batch.</param>
        /// <param name="requests">Per-group reservation requests. Each group CAS-advances from its own previous <c>reserved_high</c>.</param>
        /// <param name="cancellationToken">Cancels the reservation transaction.</param>
        /// <returns>Checkpoints in request order after each group's <c>reserved_high</c> has advanced.</returns>
        Task<IReadOnlyList<AllocatorCheckpoint>> ReserveRangesAsync(
            OwnerLease lease,
            IReadOnlyList<ReservationRequest> requests,
            CancellationToken cancellationToken);

        /// <summary>
        /// Writes availability fields and, when availability evidence exists,
        /// sets <c>count_low = 0</c> and <c>count_high</c> from that evidence.
        /// </summary>
        /// <param name="lease">The current owner lease. A mismatched generation fails the write.</param>
        /// <param name="checkpoint">
        /// Allocator watermarks to persist. <see cref="AllocatorCheckpoint.ReservedHigh"/> is not written
        /// by the production catalogue; <c>reserved_high</c> remains the reservation watermark.
        /// </param>
        /// <param name="cancellationToken">Cancels the watermark transaction.</param>
        /// <returns>A task that completes when the fenced watermark write has committed.</returns>
        Task WriteAvailabilityAsync(OwnerLease lease, AllocatorCheckpoint checkpoint, CancellationToken cancellationToken);

        /// <summary>
        /// Rewrites MySQL <c>count_high</c> from durable SQLite availability evidence after recovery.
        /// </summary>
        /// <param name="cancellationToken">Cancels the MySQL watermark writes.</param>
        /// <returns>A task that completes when every eligible group has been rewritten.</returns>
        /// <remarks>
        /// SQLite remains authoritative for <c>reserved_high</c>. This method never reads <c>count_high</c>
        /// as a reservation source and never rolls SQLite back when a MySQL write fails.
        /// </remarks>
        Task RewriteAvailabilityWatermarksAsync(CancellationToken cancellationToken);
    }

    /// <summary>Current owner lease.</summary>
    /// <param name="InstanceId">Process instance identity.</param>
    /// <param name="Generation">Durable fencing token.</param>
    internal readonly record struct OwnerLease(Guid InstanceId, ulong Generation);

    /// <summary>One fenced reservation request.</summary>
    /// <param name="GroupOctets">Exact UTF-8 group octets.</param>
    /// <param name="GroupHash">BLAKE3 group identity.</param>
    /// <param name="RangeSize">Requested reservation size.</param>
    internal readonly record struct ReservationRequest(byte[] GroupOctets, byte[] GroupHash, ulong RangeSize);

    /// <summary>Durable allocator state for one group. <c>reserved_high</c> is not <c>count_high</c>.</summary>
    internal sealed class AllocatorCheckpoint
    {
        /// <summary>Gets the exact UTF-8 group octets that identify the catalogue row.</summary>
        internal required byte[] GroupOctets { get; init; }

        /// <summary>Gets the 32-byte group hash stored with the allocator row.</summary>
        internal required byte[] GroupHash { get; init; }

        /// <summary>Highest number reserved against allocator rewind. Not <c>count_high</c>.</summary>
        internal required ulong ReservedHigh { get; set; }

        /// <summary>Highest article number recorded as allocated for this group.</summary>
        internal required ulong AllocatedHigh { get; set; }

        /// <summary>Stored published high-water persisted with availability writes.</summary>
        internal required ulong PublishedHigh { get; set; }

        /// <summary>Highest article number reported available by OverviewDB evidence. Source for <c>count_high</c> when availability evidence exists.</summary>
        internal required ulong AvailableHigh { get; set; }

        /// <summary>Next per-group allocation generation persisted with availability writes and recovered at startup.</summary>
        internal required ulong NextAllocationGeneration { get; set; }

        /// <summary>Last persisted OverviewDB availability version. Availability writes occur only when this is greater than 0 in the runtime checkpoint loop.</summary>
        internal required ulong AvailabilityVersion { get; set; }

        /// <summary>Reservation size used for the last successful range reservation.</summary>
        internal required ulong NextRangeSize { get; set; }
    }
}

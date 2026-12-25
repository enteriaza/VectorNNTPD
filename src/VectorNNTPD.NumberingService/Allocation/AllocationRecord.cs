namespace VectorNNTPD.NumberingService.Allocation
{
    /// <summary>In-memory allocation states. Numbers are never reclaimed.</summary>
    internal enum AllocationState
    {
        /// <summary>Number and generation assigned in memory.</summary>
        Allocated = 1,

        /// <summary>Producer result publication succeeded.</summary>
        ResultPublished = 2,

        /// <summary>OverviewDB membership publication succeeded.</summary>
        MembershipPublished = 3,

        /// <summary>Matching OverviewDB callback recorded.</summary>
        Confirmed = 4,

        /// <summary>Recovery left the number unprovable. The number is a gap.</summary>
        Abandoned = 5,
    }

    /// <summary>
    /// One in-memory membership allocation for an exact group and Message-ID identity.
    /// Article number 0 is never stored here.
    /// </summary>
    /// <remarks>
    /// Identity lookup uses <see cref="Identity"/> as the hash key and then verifies
    /// <see cref="GroupOctets"/> and <see cref="MessageIdOctets"/> by exact octet comparison.
    /// Durable membership state lives in <c>membership.sqlite</c>. Crash recovery reloads this record from that index.
    /// </remarks>
    internal sealed class AllocationRecord
    {
        /// <summary>Gets the 64-byte identity key: group hash concatenated with Message-ID hash.</summary>
        internal required byte[] Identity { get; init; }

        /// <summary>Gets the allocated article number. Never 0.</summary>
        internal required ulong ArticleNumber { get; init; }

        /// <summary>Gets the per-group monotonic allocation generation assigned with this number.</summary>
        internal required ulong AllocationGeneration { get; init; }

        /// <summary>Gets the owner-generation fencing token current when this number was allocated.</summary>
        internal required ulong OwnerGeneration { get; init; }

        /// <summary>Gets the producer identifier copied from the input article.</summary>
        internal required ulong ProducerId { get; init; }

        /// <summary>Gets the producer sequence copied from the input article.</summary>
        internal required ulong ProducerSeq { get; init; }

        /// <summary>Gets the UTC Unix-millisecond timestamp used for identity-map expiry.</summary>
        internal required long AllocatedUnixMs { get; init; }

        /// <summary>Current in-memory publication and confirmation state. Numbers are not reused when this advances.</summary>
        internal required AllocationState State { get; set; }

        /// <summary>Gets the exact UTF-8 group octets retained for identity verification.</summary>
        internal required byte[] GroupOctets { get; init; }

        /// <summary>Gets the exact Message-ID octets retained for identity verification.</summary>
        internal required byte[] MessageIdOctets { get; init; }

        /// <summary>Gets the 32-byte BLAKE3 group hash.</summary>
        internal required byte[] GroupHash { get; init; }

        /// <summary>Gets the 32-byte Message-ID hash.</summary>
        internal required byte[] MessageIdHash { get; init; }

        /// <summary>Gets the overview payload retained with this live identity for membership publication.</summary>
        internal required byte[] OverviewPayload { get; init; }
    }

    /// <summary>In-memory per-group allocator counters.</summary>
    /// <remarks>
    /// Allocation never proceeds past <see cref="ReservedHigh"/>.
    /// <see cref="ReservedHigh"/> is the durable reservation high-water against rewind;
    /// it is not the availability watermark written to <c>nntpgroups.count_high</c>.
    /// Article number 0 is never allocated. After <see cref="ulong.MaxValue"/> is assigned,
    /// <see cref="NextArticle"/> becomes 0 and the group is exhausted.
    /// </remarks>
    internal sealed class GroupAllocatorState
    {
        /// <summary>
        /// Serialises cursor, reservation, and allocation-counter updates for this group.
        /// Callers that mutate <see cref="NextArticle"/> or reserved counters must hold this gate.
        /// </summary>
        private readonly object _gate = new();

        /// <summary>Gets the 32-byte BLAKE3 group hash used for partition selection and hash lookup.</summary>
        internal required byte[] GroupHash { get; init; }

        /// <summary>Gets the exact UTF-8 group octets used as the in-memory dictionary key.</summary>
        internal required byte[] GroupOctets { get; init; }

        /// <summary>
        /// Highest number reserved against allocator rewind. Not <c>count_high</c>.
        /// Allocation must not assign a number greater than this value.
        /// </summary>
        internal required ulong ReservedHigh { get; set; }

        /// <summary>Highest article number assigned in memory for this group, or the abandoned reservation high-water after recovery.</summary>
        internal required ulong AllocatedHigh { get; set; }

        /// <summary>
        /// Stored published high-water. Checkpoint and watermark writes persist this value;
        /// the in-memory allocator does not advance it during allocation.
        /// </summary>
        internal required ulong PublishedHigh { get; set; }

        /// <summary>Highest article number reported available by OverviewDB evidence. This is the source for later <c>count_high</c> publication.</summary>
        internal required ulong AvailableHigh { get; set; }

        /// <summary>Next per-group allocation generation. Duplicate replay returns the original generation and does not reset this counter.</summary>
        internal required ulong NextAllocationGeneration { get; set; }

        /// <summary>Last applied OverviewDB availability version. A callback version that is not newer is ignored.</summary>
        internal required ulong AvailabilityVersion { get; set; }

        /// <summary>Next article number to assign. Starts at 1. Becomes 0 after <see cref="ulong.MaxValue"/> is allocated.</summary>
        internal required ulong NextArticle { get; set; }

        /// <summary>Reservation size used for the last successful range reservation.</summary>
        internal required ulong NextRangeSize { get; set; }

        /// <summary>Owner-generation fencing token under which this in-memory group state was created or restored.</summary>
        internal required ulong OwnerGeneration { get; set; }

        /// <summary>UTC Unix-millisecond timestamp of the last allocation or availability update.</summary>
        internal required long UpdatedUnixMs { get; set; }

        /// <summary>Allocated high-water recorded at the last checkpoint recovery or load. Not used by the allocation hot path.</summary>
        internal required long LastCheckpointAllocatedHigh { get; set; }

        /// <summary>In-flight initial reservation or replenishment task for this group, if any. Not copied by <see cref="Snapshot"/>.</summary>
        internal Task? ReservationTask { get; set; }

        /// <summary>Whether the group currently cannot replenish a reserved range.</summary>
        internal bool ReservationBlocked { get; set; }

        /// <summary>Allocations counted in the current range-size window. Not reset after replenishment.</summary>
        internal long AllocationCount { get; set; }

        /// <summary>UTC Unix-millisecond start of the current range-size measurement window.</summary>
        internal long AllocationWindowStartUnixMs { get; set; }

        /// <summary>Serialises updates for this group.</summary>
        internal object Gate => _gate;

        /// <summary>Gets remaining reserved numbers, or 0 when exhausted.</summary>
        /// <value>
        /// Zero when <see cref="NextArticle"/> is 0 or greater than <see cref="ReservedHigh"/>;
        /// otherwise the inclusive remainder through <see cref="ReservedHigh"/>.
        /// </value>
        internal ulong Remaining => NextArticle == 0 || NextArticle > ReservedHigh ? 0 : ReservedHigh - NextArticle + 1;

        /// <summary>Copies counters for checkpoint and watermark publication.</summary>
        /// <returns>
        /// A snapshot taken under <see cref="Gate"/>. <see cref="ReservationTask"/> is omitted
        /// because checkpoint callers must not observe an in-flight reservation task.
        /// </returns>
        internal GroupAllocatorState Snapshot()
        {
            lock (_gate)
            {
                return new GroupAllocatorState
                {
                    GroupHash = GroupHash,
                    GroupOctets = GroupOctets,
                    ReservedHigh = ReservedHigh,
                    AllocatedHigh = AllocatedHigh,
                    PublishedHigh = PublishedHigh,
                    AvailableHigh = AvailableHigh,
                    NextAllocationGeneration = NextAllocationGeneration,
                    AvailabilityVersion = AvailabilityVersion,
                    NextArticle = NextArticle,
                    NextRangeSize = NextRangeSize,
                    OwnerGeneration = OwnerGeneration,
                    UpdatedUnixMs = UpdatedUnixMs,
                    LastCheckpointAllocatedHigh = LastCheckpointAllocatedHigh,
                    ReservationBlocked = ReservationBlocked,
                    AllocationCount = AllocationCount,
                    AllocationWindowStartUnixMs = AllocationWindowStartUnixMs,
                };
            }
        }
    }
}

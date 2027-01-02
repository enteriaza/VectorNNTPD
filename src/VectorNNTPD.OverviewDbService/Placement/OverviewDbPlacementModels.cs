namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>Registered OverviewDB server identity.</summary>
    /// <param name="ServerId">Server identity, independent of partition identity.</param>
    /// <param name="Endpoint">Query endpoint text.</param>
    /// <param name="LocatorEndpoint">Advertised sibling locator endpoint, if registered.</param>
    public sealed record OverviewDbServerRecord(int ServerId, string Endpoint, string? LocatorEndpoint = null);

    /// <summary>Locator shard placement, ownership, generation, and local-store initialisation.</summary>
    /// <param name="ShardId">Stable shard identity.</param>
    /// <param name="ServerId">Current owner server.</param>
    /// <param name="Generation">Authoritative ownership generation.</param>
    /// <param name="State">Lifecycle state.</param>
    /// <param name="DestinationServerId">Movement destination, if recorded.</param>
    /// <param name="MovementSourceGeneration">Source generation recorded for movement, if any.</param>
    /// <param name="StoreInitialized">True after the recorded owner has successfully opened the local store.</param>
    public sealed record OverviewDbLocatorShardRecord(
        ulong ShardId,
        int ServerId,
        ulong Generation,
        OverviewDbLocatorShardState State,
        int? DestinationServerId,
        ulong? MovementSourceGeneration,
        bool StoreInitialized);

    /// <summary>Virtual bucket to physical shard mapping.</summary>
    /// <param name="BucketId">Virtual bucket identity, 0 through 65,535.</param>
    /// <param name="ShardId">Mapped physical shard identity.</param>
    public sealed record OverviewDbLocatorBucketRecord(ushort BucketId, ulong ShardId);

    /// <summary>Logical newsgroup placement row.</summary>
    /// <param name="NewsgroupId">Stable catalogue newsgroup identity.</param>
    /// <param name="Name">Canonical newsgroup name octets.</param>
    /// <param name="TailPartitionId">Current writable tail, if assigned.</param>
    /// <param name="NextUnallocated">First number not yet granted. Zero when exhausted.</param>
    /// <param name="AllocationExhausted">True when no further grants can be issued.</param>
    /// <param name="GrantSize">Configured contiguous grant size.</param>
    public sealed record OverviewDbNewsgroupRecord(
        ulong NewsgroupId,
        byte[] Name,
        ulong? TailPartitionId,
        ulong NextUnallocated,
        bool AllocationExhausted,
        ulong GrantSize);

    /// <summary>Partition placement, ownership, generation, and current grant.</summary>
    /// <param name="PartitionId">Stable partition identity.</param>
    /// <param name="NewsgroupId">Owning logical newsgroup.</param>
    /// <param name="ServerId">Current owner server.</param>
    /// <param name="Generation">Authoritative ownership generation.</param>
    /// <param name="State">Lifecycle state.</param>
    /// <param name="RangeLow">Inclusive interval low, if assigned.</param>
    /// <param name="RangeHigh">Inclusive interval high. Null on an open tail.</param>
    /// <param name="GrantId">Current grant identity, if issued.</param>
    /// <param name="GrantLow">Inclusive current grant start.</param>
    /// <param name="GrantHigh">Inclusive current grant end.</param>
    /// <param name="NextArticleNumber">Catalogue watermark for the next local assignment.</param>
    /// <param name="DrainState">Durable sealed-tail drain state. <see cref="OverviewDbDrainState.None"/> while Open.</param>
    public sealed record OverviewDbPartitionRecord(
        ulong PartitionId,
        ulong NewsgroupId,
        int ServerId,
        ulong Generation,
        OverviewDbPartitionState State,
        ulong? RangeLow,
        ulong? RangeHigh,
        ulong? GrantId,
        ulong? GrantLow,
        ulong? GrantHigh,
        ulong NextArticleNumber,
        OverviewDbDrainState DrainState);

    /// <summary>Authoritative producer-stream assignment high-water for one partition.</summary>
    /// <param name="PartitionId">Partition identity.</param>
    /// <param name="ProducerId">Stable producer identity.</param>
    /// <param name="LastAssignedSeq">Highest sequence assigned on this stream for the partition.</param>
    public sealed record OverviewDbProducerStreamRecord(
        ulong PartitionId,
        ulong ProducerId,
        ulong LastAssignedSeq);

    /// <summary>Durable article-number grant.</summary>
    /// <param name="GrantId">Grant identity.</param>
    /// <param name="NewsgroupId">Logical newsgroup.</param>
    /// <param name="PartitionId">Owner partition at issuance.</param>
    /// <param name="Generation">Owner generation at issuance.</param>
    /// <param name="GrantLow">Inclusive start.</param>
    /// <param name="GrantHigh">Inclusive end.</param>
    public sealed record OverviewDbGrantRecord(
        ulong GrantId,
        ulong NewsgroupId,
        ulong PartitionId,
        ulong Generation,
        ulong GrantLow,
        ulong GrantHigh);

    /// <summary>
    /// Exclusive write fence held across one durable append.
    /// </summary>
    /// <remarks>
    /// The MySQL implementation holds a primary named <c>GET_LOCK</c> until disposal.
    /// An ownership or generation change waits for that lock, which closes the check-then-append race.
    /// The named lock is connection-scoped: MySQL releases it if the fencing connection dies.
    /// A lost or uncertain fence must not permit acknowledgement.
    /// </remarks>
    public interface IOverviewDbAppendFence : IAsyncDisposable
    {
        /// <summary>Partition identity locked by this fence.</summary>
        ulong PartitionId { get; }

        /// <summary>Generation observed on the MySQL primary while the fence is held.</summary>
        ulong Generation { get; }

        /// <summary>Owner server observed on the MySQL primary while the fence is held.</summary>
        int ServerId { get; }

        /// <summary>
        /// Confirms that this fence is still held on a live primary connection.
        /// </summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when the fence is still valid.</returns>
        /// <exception cref="OverviewDbPlacementException">
        /// Thrown when the fencing connection is lost or the named lock is no longer held by this session.
        /// </exception>
        Task ConfirmHeldAsync(CancellationToken cancellationToken = default);
    }

    /// <summary>
    /// Exclusive locator-shard write fence held across one durable locator operation.
    /// </summary>
    /// <remarks>
    /// The MySQL implementation holds a primary named <c>GET_LOCK</c> on one connection until disposal.
    /// Live ownership, generation, state, and bucket-map reads used by the fenced operation run on that
    /// same connection. The lock is connection-scoped and is not a process lease. A lost or uncertain
    /// fence must not permit locator success. Reconnecting and continuing under a newly acquired lock
    /// is forbidden.
    /// </remarks>
    public interface IOverviewDbShardFence : IAsyncDisposable
    {
        /// <summary>Shard identity locked by this fence.</summary>
        ulong ShardId { get; }

        /// <summary>Generation observed on the MySQL primary while the fence is held.</summary>
        ulong Generation { get; }

        /// <summary>Owner server observed on the MySQL primary while the fence is held.</summary>
        int ServerId { get; }

        /// <summary>
        /// Confirms that this fence is still held on the same live primary connection.
        /// </summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when the fence is still valid.</returns>
        /// <exception cref="OverviewDbPlacementException">
        /// Thrown when the fencing connection is lost or the named lock is no longer held by this session.
        /// </exception>
        Task ConfirmHeldAsync(CancellationToken cancellationToken = default);

        /// <summary>Reads the live shard row on the fencing connection.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The live shard row.</returns>
        Task<OverviewDbLocatorShardRecord> ReadLiveShardAsync(CancellationToken cancellationToken = default);

        /// <summary>Reads the live bucket mapping on the fencing connection.</summary>
        /// <param name="bucketId">Virtual bucket identity.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The mapped shard identity.</returns>
        Task<ulong> ReadLiveBucketShardAsync(ushort bucketId, CancellationToken cancellationToken = default);

        /// <summary>
        /// Reads live mappings for the requested buckets on the fencing connection.
        /// </summary>
        /// <param name="bucketIds">Distinct virtual bucket identities.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Mapped shard identity keyed by bucket identity.</returns>
        /// <remarks>
        /// The default implementation reads each bucket through <see cref="ReadLiveBucketShardAsync"/>.
        /// A missing mapping fails closed. This is a live primary read, not a cached last-known map.
        /// </remarks>
        async Task<IReadOnlyDictionary<ushort, ulong>> ReadLiveBucketShardsAsync(
            IReadOnlyList<ushort> bucketIds,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(bucketIds);
            var mapped = new Dictionary<ushort, ulong>(bucketIds.Count);
            for (var i = 0; i < bucketIds.Count; i++)
            {
                mapped[bucketIds[i]] = await ReadLiveBucketShardAsync(bucketIds[i], cancellationToken).ConfigureAwait(false);
            }

            return mapped;
        }

        /// <summary>
        /// Reads the live shard row and the requested bucket mappings on the fencing connection.
        /// </summary>
        /// <param name="bucketIds">Distinct virtual bucket identities.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The live shard row and mapped shard identity keyed by bucket identity.</returns>
        /// <remarks>
        /// The default implementation reads the shard and each bucket through the existing live fence methods.
        /// A missing mapping fails closed. This is a live primary read, not a cached last-known map.
        /// </remarks>
        async Task<(OverviewDbLocatorShardRecord Shard, IReadOnlyDictionary<ushort, ulong> Buckets)> ReadLiveWriteAuthorityAsync(
            IReadOnlyList<ushort> bucketIds,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(bucketIds);
            var shard = await ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
            var buckets = await ReadLiveBucketShardsAsync(bucketIds, cancellationToken).ConfigureAwait(false);
            return (shard, buckets);
        }

        /// <summary>Reads every partition row on the fencing connection.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Every catalogue partition visible to the live primary.</returns>
        Task<OverviewDbPartitionRecord[]> ListPartitionsAsync(CancellationToken cancellationToken = default);

        /// <summary>Reads one partition row on the fencing connection.</summary>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The live partition row.</returns>
        Task<OverviewDbPartitionRecord> GetPartitionAsync(ulong partitionId, CancellationToken cancellationToken = default);

        /// <summary>Reads every virtual-bucket mapping on the fencing connection.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The complete live bucket map.</returns>
        Task<OverviewDbLocatorBucketRecord[]> ListLocatorBucketsAsync(CancellationToken cancellationToken = default);

        /// <summary>
        /// Transitions the locked shard among rebuild lifecycle states on the fencing connection.
        /// </summary>
        /// <param name="newState">Target state. Only Unavailable, Rebuilding, and Open are accepted.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The shard row after the transition.</returns>
        /// <remarks>
        /// Allowed transitions are Open, Copying, or Quiescing to Unavailable; Unavailable or Rebuilding
        /// to Rebuilding; Rebuilding to Unavailable; and Rebuilding to Open. Copying and Quiescing are
        /// Stage 7 movement states and are not entered here. Fence loss fails closed.
        /// </remarks>
        Task<OverviewDbLocatorShardRecord> TransitionLocatorShardStateAsync(
            OverviewDbLocatorShardState newState,
            CancellationToken cancellationToken = default);

        /// <summary>Records store initialisation on the fencing connection.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The shard row after the update.</returns>
        Task<OverviewDbLocatorShardRecord> MarkStoreInitializedAsync(CancellationToken cancellationToken = default);
    }

    /// <summary>Rebuild lifecycle transitions accepted while a locator-shard control fence is held.</summary>
    public static class OverviewDbLocatorRebuildTransitions
    {
        /// <summary>Returns whether <paramref name="from"/> may move to <paramref name="to"/> under a rebuild fence.</summary>
        /// <param name="from">Live shard state.</param>
        /// <param name="to">Requested state.</param>
        /// <returns><see langword="true"/> when the transition is a Stage 6 rebuild transition.</returns>
        public static bool IsAllowed(OverviewDbLocatorShardState from, OverviewDbLocatorShardState to) =>
            to switch
            {
                OverviewDbLocatorShardState.Unavailable =>
                    from is OverviewDbLocatorShardState.Open
                        or OverviewDbLocatorShardState.Copying
                        or OverviewDbLocatorShardState.Quiescing
                        or OverviewDbLocatorShardState.Unavailable
                        or OverviewDbLocatorShardState.Rebuilding,
                OverviewDbLocatorShardState.Rebuilding =>
                    from is OverviewDbLocatorShardState.Unavailable or OverviewDbLocatorShardState.Rebuilding,
                OverviewDbLocatorShardState.Open => from == OverviewDbLocatorShardState.Rebuilding,
                _ => false,
            };
    }

    /// <summary>
    /// Live placement and grant authority used by partition open and durable ingest.
    /// </summary>
    /// <remarks>
    /// Implementations must read the MySQL primary, or an equivalent exclusive test authority.
    /// Last-known-good ownership caches are forbidden.
    /// </remarks>
    public interface IOverviewDbPlacementCatalogue
    {
        /// <summary>Local server identity that this process is allowed to own.</summary>
        int LocalServerId { get; }

        /// <summary>Verifies the catalogue schema version on the primary.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when the schema is acceptable.</returns>
        Task VerifySchemaAsync(CancellationToken cancellationToken = default);

        /// <summary>Registers this server if it is absent, or updates the recorded membership endpoint.</summary>
        /// <param name="endpoint">Membership endpoint recorded for the server.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The registered server.</returns>
        Task<OverviewDbServerRecord> EnsureLocalServerAsync(string endpoint, CancellationToken cancellationToken = default);

        /// <summary>
        /// Registers this server if it is absent, or updates the membership and advertised locator endpoints.
        /// </summary>
        /// <param name="endpoint">Membership endpoint recorded for the server.</param>
        /// <param name="locatorEndpoint">Advertised locator endpoint recorded for the server.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The registered server.</returns>
        Task<OverviewDbServerRecord> EnsureLocalServerAsync(
            string endpoint,
            string locatorEndpoint,
            CancellationToken cancellationToken = default);

        /// <summary>Reads one server and its membership endpoint from the primary.</summary>
        /// <param name="serverId">Server identity.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The server row.</returns>
        Task<OverviewDbServerRecord> GetServerAsync(int serverId, CancellationToken cancellationToken = default);

        /// <summary>Reads one partition from the primary.</summary>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The partition row.</returns>
        Task<OverviewDbPartitionRecord> GetPartitionAsync(ulong partitionId, CancellationToken cancellationToken = default);

        /// <summary>Reads one newsgroup from the primary.</summary>
        /// <param name="newsgroupId">Newsgroup identity.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The newsgroup row.</returns>
        Task<OverviewDbNewsgroupRecord> GetNewsgroupAsync(ulong newsgroupId, CancellationToken cancellationToken = default);

        /// <summary>Reads one newsgroup by canonical name octets.</summary>
        /// <param name="name">Canonical newsgroup name.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The newsgroup row.</returns>
        Task<OverviewDbNewsgroupRecord> GetNewsgroupByNameAsync(ReadOnlyMemory<byte> name, CancellationToken cancellationToken = default);

        /// <summary>
        /// Creates a logical newsgroup and its initial writable tail on this server.
        /// </summary>
        /// <param name="newsgroupId">Stable newsgroup identity.</param>
        /// <param name="name">Canonical name octets.</param>
        /// <param name="partitionId">Initial tail partition identity.</param>
        /// <param name="grantSize">Contiguous grant size.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The created partition.</returns>
        Task<OverviewDbPartitionRecord> CreateNewsgroupWithTailAsync(
            ulong newsgroupId,
            ReadOnlyMemory<byte> name,
            ulong partitionId,
            ulong grantSize,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Confirms that this process may open <paramref name="partitionId"/> as the recorded local owner.
        /// </summary>
        /// <remarks>
        /// Open partitions may ingest. Sealed partitions may be opened for identity lookup, already-present
        /// memberships, and Decision 3 drain of already assigned producer sequences.
        /// Creating partitions may be opened by the recorded owner before the replacement is published.
        /// </remarks>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The live partition row.</returns>
        Task<OverviewDbPartitionRecord> EnsureLocalOwnerAsync(ulong partitionId, CancellationToken cancellationToken = default);

        /// <summary>
        /// Acquires the exclusive append fence after a live primary ownership and generation check.
        /// </summary>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="expectedGeneration">Generation observed when the partition was opened.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A fence that must be held until the durable append completes.</returns>
        Task<IOverviewDbAppendFence> AcquireAppendFenceAsync(
            ulong partitionId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Returns the current grant, or issues the next contiguous block, for the writable tail.
        /// </summary>
        /// <remarks>
        /// An Open tail may receive a new grant. A Sealed owner may consume only its remaining grant
        /// so Decision 3 drain can number already assigned sequences. A sealed partition never receives
        /// a newly issued grant.
        /// </remarks>
        /// <param name="newsgroupId">Logical newsgroup.</param>
        /// <param name="partitionId">Requesting tail partition.</param>
        /// <param name="generation">Requesting generation.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The durable current grant.</returns>
        Task<OverviewDbGrantRecord> EnsureGrantAsync(
            ulong newsgroupId,
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Records local grant consumption. The next number must stay inside the current grant or advance by a gapless step.
        /// </summary>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="generation">Current generation.</param>
        /// <param name="nextArticleNumber">Next local article number after consumption.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when the watermark is durable.</returns>
        Task PersistNextArticleNumberAsync(
            ulong partitionId,
            ulong generation,
            ulong nextArticleNumber,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Increments generation and optionally changes owner. Waits for any held append fence.
        /// </summary>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="expectedGeneration">Generation that must still be current.</param>
        /// <param name="newServerId">Owner after the transition.</param>
        /// <param name="newState">State after the transition.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The partition row after the transition.</returns>
        Task<OverviewDbPartitionRecord> TransitionOwnershipAsync(
            ulong partitionId,
            ulong expectedGeneration,
            int newServerId,
            OverviewDbPartitionState newState,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Assigns or confirms one producer sequence on a partition stream.
        /// </summary>
        /// <remarks>
        /// Assignment is the durable pre-seal eligibility record. A new sequence may be assigned only
        /// while the partition is Open. After seal, only an already assigned sequence is confirmed.
        /// The named partition fence serialises assignment against seal.
        /// </remarks>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="producerId">Stable producer identity.</param>
        /// <param name="producerSeq">Sequence to assign or confirm.</param>
        /// <param name="generation">Generation observed by the publisher.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The durable last-assigned sequence after the operation.</returns>
        Task<ulong> AssignProducerSequenceAsync(
            ulong partitionId,
            ulong producerId,
            ulong producerSeq,
            ulong generation,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Assigns a contiguous producer-sequence range in one fenced catalogue transaction.
        /// </summary>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="producerId">Stable producer identity.</param>
        /// <param name="firstProducerSeq">First sequence in the contiguous range.</param>
        /// <param name="lastProducerSeq">Last sequence in the contiguous range.</param>
        /// <param name="generation">Generation observed by the publisher.</param>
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
            if (firstProducerSeq == 0 || lastProducerSeq < firstProducerSeq)
            {
                throw new OverviewDbPlacementException("Producer sequence range assignment requires a contiguous non-zero range.");
            }

            ulong assigned = 0;
            for (var seq = firstProducerSeq; seq <= lastProducerSeq; seq++)
            {
                assigned = await AssignProducerSequenceAsync(partitionId, producerId, seq, generation, cancellationToken)
                    .ConfigureAwait(false);
            }

            return assigned;
        }

        /// <summary>Reads every producer stream that has an assigned sequence on the partition.</summary>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The durable producer-stream assignment rows.</returns>
        Task<OverviewDbProducerStreamRecord[]> GetProducerStreamsAsync(
            ulong partitionId,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Persists drain completion when the partition is sealed and still draining.
        /// </summary>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="generation">Live generation.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The partition row after the completion attempt.</returns>
        Task<OverviewDbPartitionRecord> TryCompleteDrainAsync(
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Persists drain completion while the caller already holds the partition append fence.
        /// </summary>
        /// <param name="partitionId">Partition identity.</param>
        /// <param name="generation">Live generation.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The partition row after the completion attempt.</returns>
        Task<OverviewDbPartitionRecord> MarkDrainCompleteAsync(
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Records a Creating replacement for a sealed, drain-complete tail.
        /// </summary>
        /// <remarks>
        /// The replacement is not writable and is not the newsgroup tail until
        /// <see cref="CompleteReplacementTailAsync"/> commits the initial grant and Open state.
        /// A retry returns the same replacement identity.
        /// </remarks>
        /// <param name="newsgroupId">Logical newsgroup.</param>
        /// <param name="previousPartitionId">Sealed predecessor that is the current tail.</param>
        /// <param name="ownerServerId">Registered owner of the replacement.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The Creating or already published replacement partition.</returns>
        Task<OverviewDbPartitionRecord> BeginReplacementTailAsync(
            ulong newsgroupId,
            ulong previousPartitionId,
            int ownerServerId,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Issues the initial grant, marks the replacement Open, and publishes it as the writable tail.
        /// </summary>
        /// <param name="previousPartitionId">Sealed predecessor.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The Open replacement partition.</returns>
        Task<OverviewDbPartitionRecord> CompleteReplacementTailAsync(
            ulong previousPartitionId,
            CancellationToken cancellationToken = default);

        /// <summary>Reads the recorded replacement for a predecessor, if one exists.</summary>
        /// <param name="previousPartitionId">Sealed predecessor.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The replacement partition, or <see langword="null"/> when none is recorded.</returns>
        Task<OverviewDbPartitionRecord?> TryGetReplacementTailAsync(
            ulong previousPartitionId,
            CancellationToken cancellationToken = default);

        /// <summary>Reads every partition row from the primary, including historical and sealed partitions.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Every catalogue partition.</returns>
        Task<OverviewDbPartitionRecord[]> ListPartitionsAsync(CancellationToken cancellationToken = default);

        /// <summary>Reads every locator shard row from the primary.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Every catalogue shard.</returns>
        Task<OverviewDbLocatorShardRecord[]> ListLocatorShardsAsync(CancellationToken cancellationToken = default);

        /// <summary>Reads every locator shard whose live owner is this process.</summary>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Locally owned shards.</returns>
        Task<OverviewDbLocatorShardRecord[]> ListLocallyOwnedLocatorShardsAsync(CancellationToken cancellationToken = default);

        /// <summary>Reads one locator shard from the primary.</summary>
        /// <param name="shardId">Shard identity.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The shard row.</returns>
        Task<OverviewDbLocatorShardRecord> GetLocatorShardAsync(ulong shardId, CancellationToken cancellationToken = default);

        /// <summary>Reads live locator-shard rows for the requested shard identities.</summary>
        /// <param name="shardIds">Distinct shard identities.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Live shard rows keyed by shard identity.</returns>
        /// <remarks>
        /// The default implementation reads each shard through <see cref="GetLocatorShardAsync"/>.
        /// A missing shard fails closed. This is a live primary read, not a cached last-known owner.
        /// </remarks>
        async Task<IReadOnlyDictionary<ulong, OverviewDbLocatorShardRecord>> GetLocatorShardsAsync(
            IReadOnlyList<ulong> shardIds,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(shardIds);
            var shards = new Dictionary<ulong, OverviewDbLocatorShardRecord>(shardIds.Count);
            for (var i = 0; i < shardIds.Count; i++)
            {
                shards[shardIds[i]] = await GetLocatorShardAsync(shardIds[i], cancellationToken).ConfigureAwait(false);
            }

            return shards;
        }

        /// <summary>Reads the live shard identity mapped to one virtual bucket.</summary>
        /// <param name="bucketId">Virtual bucket identity.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The mapped shard identity.</returns>
        Task<ulong> GetLocatorBucketShardAsync(ushort bucketId, CancellationToken cancellationToken = default);

        /// <summary>Reads live shard identities for the requested virtual buckets.</summary>
        /// <param name="bucketIds">Distinct virtual bucket identities.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Mapped shard identity keyed by bucket identity.</returns>
        /// <remarks>
        /// The default implementation reads each bucket through <see cref="GetLocatorBucketShardAsync"/>.
        /// A missing mapping fails closed. This is a live primary read, not a cached last-known map.
        /// </remarks>
        async Task<IReadOnlyDictionary<ushort, ulong>> GetLocatorBucketShardsAsync(
            IReadOnlyList<ushort> bucketIds,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(bucketIds);
            var mapped = new Dictionary<ushort, ulong>(bucketIds.Count);
            for (var i = 0; i < bucketIds.Count; i++)
            {
                mapped[bucketIds[i]] = await GetLocatorBucketShardAsync(bucketIds[i], cancellationToken).ConfigureAwait(false);
            }

            return mapped;
        }

        /// <summary>
        /// Acquires the exclusive locator-shard fence after a live primary ownership and generation check.
        /// </summary>
        /// <param name="shardId">Shard identity.</param>
        /// <param name="expectedGeneration">Generation observed when the shard was opened.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A fence that must be held until the durable locator operation completes.</returns>
        Task<IOverviewDbShardFence> AcquireShardFenceAsync(
            ulong shardId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Acquires the locator-shard fence for a control operation that does not require a writable state.
        /// </summary>
        /// <param name="shardId">Shard identity.</param>
        /// <param name="expectedGeneration">Generation that must still be current.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A fence held on one primary connection.</returns>
        Task<IOverviewDbShardFence> AcquireShardControlFenceAsync(
            ulong shardId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Records that the recorded owner has successfully opened the local shard store.
        /// </summary>
        /// <param name="shardId">Shard identity.</param>
        /// <param name="expectedGeneration">Live generation.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The shard row after the update.</returns>
        Task<OverviewDbLocatorShardRecord> MarkLocatorShardStoreInitializedAsync(
            ulong shardId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Marks a locally owned shard Unavailable after damaged recovery or missing initialised storage.
        /// </summary>
        /// <param name="shardId">Shard identity.</param>
        /// <param name="expectedGeneration">Live generation.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The shard row after the transition.</returns>
        Task<OverviewDbLocatorShardRecord> MarkLocatorShardUnavailableAsync(
            ulong shardId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default);

        /// <summary>Reads the unresolved or most recent movement for <paramref name="shardId"/>.</summary>
        /// <param name="shardId">Physical shard identity.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The movement row, or <see langword="null"/> when none exists.</returns>
        Task<OverviewDbLocatorMovementRecord?> GetLocatorMovementAsync(
            ulong shardId,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Records a durable movement identity and transitions a locally owned Open shard to Copying.
        /// </summary>
        /// <param name="shardId">Physical shard identity.</param>
        /// <param name="destinationServerId">Registered destination server.</param>
        /// <param name="expectedGeneration">Live source generation.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The durable movement row.</returns>
        Task<OverviewDbLocatorMovementRecord> BeginLocatorMovementAsync(
            ulong shardId,
            int destinationServerId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default);

        /// <summary>Records a durable movement phase and optional catch-up watermarks.</summary>
        /// <param name="movementId">Movement identity.</param>
        /// <param name="phase">Requested phase.</param>
        /// <param name="sourceLogSeq">Source locator watermark.</param>
        /// <param name="destinationLogSeq">Destination staging watermark.</param>
        /// <param name="recordCount">Verified membership count.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The movement row after the update.</returns>
        Task<OverviewDbLocatorMovementRecord> UpdateLocatorMovementAsync(
            ulong movementId,
            OverviewDbLocatorMovementPhase phase,
            ulong sourceLogSeq,
            ulong destinationLogSeq,
            int recordCount,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Switches locator-shard ownership to the recorded destination in one primary transaction.
        /// </summary>
        /// <param name="movementId">Movement identity that must still be CaughtUp.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The shard row after the switch.</returns>
        Task<OverviewDbLocatorShardRecord> SwitchLocatorMovementAsync(
            ulong movementId,
            CancellationToken cancellationToken = default);

        /// <summary>
        /// Cancels a movement before the ownership switch and restores source Open when still valid.
        /// </summary>
        /// <param name="movementId">Movement identity.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The movement row after cancellation.</returns>
        Task<OverviewDbLocatorMovementRecord> CancelLocatorMovementAsync(
            ulong movementId,
            CancellationToken cancellationToken = default);

        /// <summary>Records that destination activation completed and the shard is Open.</summary>
        /// <param name="movementId">Movement identity.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>The movement row after completion.</returns>
        Task<OverviewDbLocatorMovementRecord> CompleteLocatorMovementAsync(
            ulong movementId,
            CancellationToken cancellationToken = default);
    }
}

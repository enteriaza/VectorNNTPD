using System.Collections.Concurrent;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Configuration;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Logging;

namespace VectorNNTPD.NumberingService.Allocation
{
    /// <summary>Outcome of allocating or recognising one article.</summary>
    /// <remarks>
    /// Exactly one of a successful allocation, a live duplicate replay, a permanent reject,
    /// or an unsettled retryable failure is reported. Cross-post memberships succeed or fail together.
    /// </remarks>
    internal sealed class AllocationBatch
    {
        /// <summary>Gets the per-membership allocations. Empty when the article was rejected or left unsettled.</summary>
        internal required IReadOnlyList<AllocationRecord> Allocations { get; init; }

        /// <summary>Gets whether every requested membership was already live and the original numbers were returned.</summary>
        internal required bool Duplicate { get; init; }

        /// <summary>Gets whether the article was permanently rejected.</summary>
        internal required bool Rejected { get; init; }

        /// <summary>Gets whether allocation must be retried later, for example when accepting is stopped or a reserved range is exhausted.</summary>
        internal required bool Unsettled { get; init; }

        /// <summary>Gets the reject or unsettled reason. <see langword="null"/> on a successful allocation or duplicate replay.</summary>
        internal string? RejectReason { get; init; }
    }

    /// <summary>
    /// Partitioned in-memory allocator. One group is serial; different partitions allocate concurrently.
    /// Steady-state allocation does not wait for reservation I/O or OverviewDB. Membership insert
    /// waits for the covering SQLite commit after the group lock is released so concurrent inserts
    /// can group-commit.
    /// </summary>
    /// <remarks>
    /// Numbers are assigned only from the in-memory reserved range. Article number 0 is never allocated.
    /// A group with remaining reserved numbers does not wait for catalogue I/O. An exhausted group
    /// waits for range reservation in <see cref="GetOrCreateGroupAsync"/>; if the cursor is still
    /// exhausted after locks are taken, allocation returns unsettled rather than assigning past
    /// <c>reserved_high</c>. Reservation writes durable <c>reserved_high</c> and does not publish
    /// unused reserved numbers as <c>count_high</c>.
    /// </remarks>
    internal sealed class NumberingAllocator
    {
        /// <summary>Durable reservation and known-group catalogue.</summary>
        private readonly INumberingCatalogue _catalogue;

        /// <summary>Range-size, replenish-threshold, and partition-count options.</summary>
        private readonly NumberingOptions _options;

        /// <summary>Clock for allocation timestamps and range-size rate windows.</summary>
        private readonly TimeProvider _timeProvider;

        /// <summary>Optional allocation and reservation metrics.</summary>
        private readonly NumberingMetrics? _metrics;

        /// <summary>Optional reservation logger. Reservation failures are logged when this is non-null.</summary>
        private readonly ILogger? _logger;

        /// <summary>Durable membership index used for duplicate replay.</summary>
        private readonly MembershipIndex _identities;

        /// <summary>In-memory group state partitioned by the first hash byte.</summary>
        private readonly ConcurrentDictionary<GroupNameKey, GroupAllocatorState>[] _partitions;

        /// <summary>
        /// Groups that completed a callback snapshot at version 0 with no available article.
        /// First committed availability can still unblock them.
        /// </summary>
        private readonly ConcurrentDictionary<GroupNameKey, byte> _blockedGroups = new(GroupNameKeyComparer.Instance);

        /// <summary>Current owner lease. Generation 0 means ownership has not been installed.</summary>
        private OwnerLease _lease;

        /// <summary>1 while allocation is accepted; 0 after <see cref="SetAccepting"/> is called with false.</summary>
        private int _accepting = 1;

        /// <summary>Creates the allocator.</summary>
        /// <param name="catalogue">Durable reservation and known-group catalogue.</param>
        /// <param name="options">Range-size, replenish-threshold, and partition-count options.</param>
        /// <param name="timeProvider">Clock for allocation timestamps and range-size rate windows.</param>
        /// <param name="identities">Durable membership index used for duplicate replay.</param>
        /// <param name="metrics">Optional allocation and reservation metrics.</param>
        /// <param name="logger">Optional reservation logger. Reservation failures are logged when this is non-null.</param>
        internal NumberingAllocator(
            INumberingCatalogue catalogue,
            NumberingOptions options,
            TimeProvider timeProvider,
            MembershipIndex identities,
            NumberingMetrics? metrics = null,
            ILogger? logger = null)
        {
            _catalogue = catalogue;
            _options = options;
            _timeProvider = timeProvider;
            _identities = identities;
            _metrics = metrics;
            _logger = logger;
            _partitions = new ConcurrentDictionary<GroupNameKey, GroupAllocatorState>[Math.Max(1, options.AllocatorPartitionCount)];
            for (var i = 0; i < _partitions.Length; i++)
            {
                _partitions[i] = new ConcurrentDictionary<GroupNameKey, GroupAllocatorState>(GroupNameKeyComparer.Instance);
            }
        }

        /// <summary>Gets the membership index.</summary>
        /// <value>The membership index supplied at construction.</value>
        internal MembershipIndex Identities => _identities;

        /// <summary>Gets the number of groups that cannot replenish.</summary>
        /// <value>The count of groups currently marked reservation-blocked after a failed reservation.</value>
        internal int ReservationBlockedGroups => _blockedGroups.Count;

        /// <summary>Snapshots remaining reserved capacity across active groups for background metrics.</summary>
        /// <returns>Minimum remaining reserved numbers and blocked, exhausted, and active group counts.</returns>
        /// <remarks>
        /// Each group is inspected under its own gate. The walk is not a single allocator-wide snapshot
        /// and is not used by the allocation hot path.
        /// </remarks>
        internal ReservationCapacity SnapshotCapacity()
        {
            ulong minRemaining = ulong.MaxValue;
            var exhausted = 0;
            var active = 0;
            foreach (var partition in _partitions)
            {
                foreach (var pair in partition)
                {
                    lock (pair.Value.Gate)
                    {
                        active++;
                        var remaining = pair.Value.Remaining;
                        if (remaining < minRemaining)
                        {
                            minRemaining = remaining;
                        }

                        if (remaining == 0)
                        {
                            exhausted++;
                        }
                    }
                }
            }

            return new ReservationCapacity(active == 0 ? 0 : minRemaining, _blockedGroups.Count, exhausted, active);
        }

        /// <summary>Gets whether any active group currently lacks a remaining reserved number.</summary>
        /// <value>
        /// <see langword="true"/> when any restored or allocated group has <see cref="GroupAllocatorState.Remaining"/> equal to 0.
        /// Each group is inspected under its own gate; the walk is not a single allocator-wide snapshot.
        /// </value>
        internal bool HasExhaustedActiveGroup
        {
            get
            {
                foreach (var partition in _partitions)
                {
                    foreach (var pair in partition)
                    {
                        lock (pair.Value.Gate)
                        {
                            if (pair.Value.Remaining == 0)
                            {
                                return true;
                            }
                        }
                    }
                }

                return false;
            }
        }

        /// <summary>Reserves a new range for every recovered group whose remaining cursor is exhausted.</summary>
        /// <param name="cancellationToken">Cancels waiting for an in-flight reservation. Catalogue reservation itself uses <see cref="CancellationToken.None"/>.</param>
        /// <returns>A task that completes when every exhausted recovered group has a remaining reserved number, or a reservation throws.</returns>
        /// <remarks>
        /// Inactive catalogue groups that were never reserved are not present here and receive no reservation.
        /// </remarks>
        internal async Task ReserveExhaustedGroupsAsync(CancellationToken cancellationToken)
        {
            foreach (var group in SnapshotGroups())
            {
                if (group.Remaining != 0)
                {
                    continue;
                }

                var state = TryGetGroupByHash(group.GroupHash);
                if (state is not null)
                {
                    await EnsureRangeAsync(state, cancellationToken).ConfigureAwait(false);
                }
            }
        }

        /// <summary>Sets the current owner lease.</summary>
        /// <param name="lease">The fenced owner lease whose generation is stamped onto new allocations.</param>
        internal void SetLease(OwnerLease lease) => _lease = lease;

        /// <summary>Stops or resumes new allocation.</summary>
        /// <param name="accepting">
        /// <see langword="true"/> to accept allocation; <see langword="false"/> to return unsettled
        /// without assigning numbers. Construction starts in the accepting state.
        /// </param>
        internal void SetAccepting(bool accepting) => Interlocked.Exchange(ref _accepting, accepting ? 1 : 0);

        /// <summary>Installs recovered group state. Inactive groups remain unreserved.</summary>
        /// <param name="state">Recovered in-memory counters for one previously reserved group.</param>
        /// <remarks>
        /// Recovery may install <see cref="GroupAllocatorState.NextArticle"/> past
        /// <see cref="GroupAllocatorState.ReservedHigh"/> when the previous range is unprovable.
        /// The unused remainder is then abandoned and a later reservation resumes above the durable high-water.
        /// </remarks>
        internal void RestoreGroup(GroupAllocatorState state)
        {
            Partition(state.GroupHash)[GroupName.Key(state.GroupOctets)] = state;
        }

        /// <summary>Returns a snapshot of every active group.</summary>
        /// <returns>
        /// Independently snapshotted group counters. Each snapshot is taken under that group's gate;
        /// the list is not a single allocator-wide lock.
        /// </returns>
        internal IReadOnlyList<GroupAllocatorState> SnapshotGroups()
        {
            var groups = new List<GroupAllocatorState>();
            foreach (var partition in _partitions)
            {
                foreach (var pair in partition)
                {
                    groups.Add(pair.Value.Snapshot());
                }
            }

            return groups;
        }

        /// <summary>Looks up one active group by hash.</summary>
        /// <param name="groupHash">32-byte group hash.</param>
        /// <returns>The live group state, or <see langword="null"/> when the group is not active in memory.</returns>
        internal GroupAllocatorState? TryGetGroupByHash(ReadOnlySpan<byte> groupHash)
        {
            foreach (var pair in Partition(groupHash))
            {
                if (pair.Value.GroupHash.AsSpan().SequenceEqual(groupHash))
                {
                    return pair.Value;
                }
            }

            return null;
        }

        /// <summary>Applies availability evidence to an active group.</summary>
        /// <param name="groupHash">32-byte group hash identifying the active group.</param>
        /// <param name="availableHigh">Availability high-water reported by OverviewDB evidence.</param>
        /// <param name="availabilityVersion">Monotonic availability version from the callback.</param>
        /// <returns>
        /// <see langword="true"/> when the group exists and <paramref name="availabilityVersion"/> is newer
        /// than the last applied version; otherwise <see langword="false"/>.
        /// </returns>
        /// <remarks>
        /// This updates in-memory <see cref="GroupAllocatorState.AvailableHigh"/> only.
        /// It does not write MySQL or <c>nntpgroups.count_high</c>.
        /// </remarks>
        internal bool TryApplyAvailability(ReadOnlySpan<byte> groupHash, ulong availableHigh, ulong availabilityVersion)
        {
            var group = TryGetGroupByHash(groupHash);
            if (group is null)
            {
                return false;
            }

            lock (group.Gate)
            {
                if (availabilityVersion <= group.AvailabilityVersion)
                {
                    return false;
                }

                group.AvailableHigh = availableHigh;
                group.AvailabilityVersion = availabilityVersion;
                group.UpdatedUnixMs = _timeProvider.GetUtcNow().ToUnixTimeMilliseconds();
                return true;
            }
        }

        /// <summary>
        /// Allocates one number per membership, or returns the durable allocations for a live duplicate.
        /// Cross-post allocation is all-or-nothing.
        /// </summary>
        /// <param name="producerId">Producer identifier stored on each new allocation.</param>
        /// <param name="producerSeq">Producer sequence stored on each new allocation.</param>
        /// <param name="overviewPayload">Overview payload retained with each new live identity.</param>
        /// <param name="groupOctets">Exact UTF-8 group octets named by the article. Duplicate names are collapsed by exact octets.</param>
        /// <param name="messageIdOctets">Exact Message-ID octets used for identity hashing and verification.</param>
        /// <param name="cancellationToken">Cancels waiting for an in-flight range reservation.</param>
        /// <param name="persistMembership">
        /// <see langword="true"/> to insert the assigned memberships before returning.
        /// <see langword="false"/> to leave a fresh assignment in flight so the caller can persist a larger batch.
        /// </param>
        /// <returns>
        /// A batch that is a fresh allocation, a live duplicate replay, a permanent reject,
        /// or an unsettled retryable failure.
        /// </returns>
        /// <remarks>
        /// Groups are locked in group-hash order to avoid deadlock. Identity lookup uses exact group
        /// and Message-ID octets. A partial live identity set is rejected. Article number 0 is never assigned.
        /// Catalogue reservation started from this path uses <see cref="CancellationToken.None"/>.
        /// When <paramref name="persistMembership"/> is <see langword="false"/>, a fresh assignment remains
        /// in flight until the caller invokes <see cref="PersistAssigned"/> or <see cref="AbandonAssigned"/>.
        /// A live identity replay is returned even when the producer sequence is still incomplete.
        /// A fresh allocation that reuses an incomplete producer sequence for a different Message-ID is
        /// rejected without assigning numbers or changing the original remainder.
        /// </remarks>
        /// <exception cref="InvalidOperationException">
        /// Thrown when an exhausted group cannot obtain a reserved range, or when a newly allocated
        /// identity is inserted twice.
        /// </exception>
        internal async Task<AllocationBatch> AllocateAsync(
            ulong producerId,
            ulong producerSeq,
            ReadOnlyMemory<byte> overviewPayload,
            IReadOnlyList<byte[]> groupOctets,
            ReadOnlyMemory<byte> messageIdOctets,
            CancellationToken cancellationToken,
            bool persistMembership = true)
        {
            if (Volatile.Read(ref _accepting) == 0)
            {
                return Unsettled("NumberingService is not accepting allocations.");
            }

            if (_identities.IsExhausted)
            {
                return Unsettled("Membership index is unhealthy.");
            }

            var groups = CollapseGroups(groupOctets);
            if (groups.Count == 0)
            {
                return Reject("Article names no newsgroup.");
            }

            var lookups = new List<(byte[] Group, byte[] Identity, byte[] GroupHash, byte[] MessageIdHash)>(groups.Count);
            var retainedMessageIdHash = new byte[NumberingLimits.HashLength];
            NumberingIdentity.HashMessageId(messageIdOctets.Span, retainedMessageIdHash);
            foreach (var group in groups)
            {
                var storedGroupHash = new byte[NumberingLimits.HashLength];
                NumberingIdentity.HashGroup(group, storedGroupHash);
                var storedIdentity = new byte[NumberingLimits.IdentityLength];
                NumberingIdentity.WriteIdentity(storedGroupHash, retainedMessageIdHash, storedIdentity);
                lookups.Add((group, storedIdentity, storedGroupHash, retainedMessageIdHash));
            }

            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                foreach (var lookup in lookups)
                {
                    try
                    {
                        await _identities.WaitForInflightAsync(lookup.Identity, cancellationToken).ConfigureAwait(false);
                    }
                    catch (InvalidOperationException)
                    {
                    }
                }

                var probe = ProbeLiveIdentities(groups, messageIdOctets.Span);
                if (probe.Rejected)
                {
                    return Reject(probe.RejectReason!);
                }

                if (probe.AllLive)
                {
                    _metrics?.RecordReuse();
                    return new AllocationBatch
                    {
                        Allocations = probe.Live,
                        Duplicate = true,
                        Rejected = false,
                        Unsettled = false,
                    };
                }

                if (probe.AnyLive)
                {
                    return Reject("Partial live identity set cannot be allocated.");
                }

                var states = new GroupAllocatorState[lookups.Count];
                for (var i = 0; i < lookups.Count; i++)
                {
                    states[i] = await GetOrCreateGroupAsync(lookups[i].Group, lookups[i].GroupHash, cancellationToken).ConfigureAwait(false);
                }

                var order = Enumerable.Range(0, states.Length)
                    .OrderBy(i => states[i].GroupHash, ByteArrayComparer.Instance)
                    .ToArray();
                var locked = new List<GroupAllocatorState>(states.Length);
                List<AllocationRecord>? pendingInsert = null;
                var reservedSequence = false;
                try
                {
                    foreach (var index in order)
                    {
                        Monitor.Enter(states[index].Gate);
                        locked.Add(states[index]);
                    }

                    var inflight = false;
                    var replay = new List<AllocationRecord>(lookups.Count);
                    var replayAll = true;
                    foreach (var lookup in lookups)
                    {
                        if (_identities.IsInflight(lookup.Identity))
                        {
                            inflight = true;
                            break;
                        }

                        if (_identities.TryGet(lookup.Identity, lookup.Group, messageIdOctets.Span, out var existing))
                        {
                            replay.Add(existing!);
                        }
                        else
                        {
                            replayAll = false;
                        }
                    }

                    if (inflight)
                    {
                        continue;
                    }

                    if (replayAll)
                    {
                        _metrics?.RecordReuse();
                        return new AllocationBatch
                        {
                            Allocations = replay,
                            Duplicate = true,
                            Rejected = false,
                            Unsettled = false,
                        };
                    }

                    foreach (var state in states)
                    {
                        if (state.NextArticle == 0 || state.NextArticle > state.ReservedHigh)
                        {
                            return Unsettled("Reserved range is exhausted.");
                        }

                        if (state.NextArticle == ulong.MaxValue && state.AllocatedHigh == ulong.MaxValue)
                        {
                            return Reject("Article-number range is exhausted.");
                        }
                    }

                    if (!_identities.TryReserveProducerSequence(producerId, producerSeq))
                    {
                        return Reject("Producer sequence is still incomplete.");
                    }

                    reservedSequence = true;
                    var received = _timeProvider.GetUtcNow().ToUnixTimeMilliseconds();
                    var allocations = new List<AllocationRecord>(lookups.Count);
                    var retainedMessageId = messageIdOctets.ToArray();
                    var retainedPayload = overviewPayload.ToArray();
                    try
                    {
                        for (var i = 0; i < lookups.Count; i++)
                        {
                            var state = states[i];
                            var articleNumber = state.NextArticle;
                            if (articleNumber == 0)
                            {
                                _identities.ReleaseProducerSequence(producerId, producerSeq);
                                reservedSequence = false;
                                return Reject("Article number 0 is never allocated.");
                            }

                            state.NextArticle = articleNumber == ulong.MaxValue ? 0 : articleNumber + 1;
                            if (articleNumber > state.AllocatedHigh)
                            {
                                state.AllocatedHigh = articleNumber;
                            }

                            var generation = state.NextAllocationGeneration;
                            state.NextAllocationGeneration++;
                            state.UpdatedUnixMs = received;
                            state.AllocationCount++;
                            var record = new AllocationRecord
                            {
                                Identity = lookups[i].Identity,
                                ArticleNumber = articleNumber,
                                AllocationGeneration = generation,
                                OwnerGeneration = _lease.Generation,
                                ProducerId = producerId,
                                ProducerSeq = producerSeq,
                                AllocatedUnixMs = received,
                                State = AllocationState.Allocated,
                                GroupOctets = state.GroupOctets,
                                MessageIdOctets = retainedMessageId,
                                GroupHash = state.GroupHash,
                                MessageIdHash = retainedMessageIdHash,
                                OverviewPayload = retainedPayload,
                            };
                            allocations.Add(record);
                            _metrics?.RecordFresh();
                            MaybeStartReplenishment(state);
                        }

                        _identities.RegisterInflight(allocations);
                        pendingInsert = allocations;
                    }
                    catch
                    {
                        _identities.ReleaseProducerSequence(producerId, producerSeq);
                        reservedSequence = false;
                        throw;
                    }
                }
                finally
                {
                    for (var i = locked.Count - 1; i >= 0; i--)
                    {
                        Monitor.Exit(locked[i].Gate);
                    }
                }

                if (pendingInsert is null)
                {
                    if (reservedSequence)
                    {
                        _identities.ReleaseProducerSequence(producerId, producerSeq);
                    }

                    continue;
                }

                if (!persistMembership)
                {
                    return new AllocationBatch
                    {
                        Allocations = pendingInsert,
                        Duplicate = false,
                        Rejected = false,
                        Unsettled = false,
                    };
                }

                Exception? insertError = null;
                try
                {
                    _identities.Insert(pendingInsert);
                    return new AllocationBatch
                    {
                        Allocations = pendingInsert,
                        Duplicate = false,
                        Rejected = false,
                        Unsettled = false,
                    };
                }
                catch (Exception ex)
                {
                    insertError = ex;
                    throw;
                }
                finally
                {
                    _identities.CompleteInflight(pendingInsert, insertError);
                    _identities.ReleaseProducerSequences(pendingInsert);
                }
            }
        }

        /// <summary>Persists previously assigned memberships and completes their in-flight waits.</summary>
        /// <param name="records">
        /// Fresh memberships assigned with <c>persistMembership: false</c>. Consecutive memberships that
        /// share a producer identity and sequence form one durable article remainder.
        /// </param>
        /// <exception cref="InvalidOperationException">The membership insert failed.</exception>
        /// <remarks>
        /// The covering SQLite commit uses <c>synchronous=FULL</c>. Publication of the assigned numbers
        /// must wait for this method to return successfully.
        /// </remarks>
        internal void PersistAssigned(IReadOnlyList<AllocationRecord> records)
        {
            ArgumentNullException.ThrowIfNull(records);
            if (records.Count == 0)
            {
                return;
            }

            Exception? insertError = null;
            try
            {
                _identities.Insert(records);
            }
            catch (Exception ex)
            {
                insertError = ex;
                throw;
            }
            finally
            {
                _identities.CompleteInflight(records, insertError);
                _identities.ReleaseProducerSequences(records);
            }
        }

        /// <summary>Completes in-flight waits for assigned memberships that will not be persisted.</summary>
        /// <param name="records">Fresh memberships assigned with <c>persistMembership: false</c>.</param>
        /// <param name="error">Failure that prevented persistence.</param>
        internal void AbandonAssigned(IReadOnlyList<AllocationRecord> records, Exception error)
        {
            ArgumentNullException.ThrowIfNull(records);
            ArgumentNullException.ThrowIfNull(error);
            if (records.Count == 0)
            {
                return;
            }

            _identities.CompleteInflight(records, error);
            _identities.ReleaseProducerSequences(records);
        }

        /// <summary>Returns active group state, reserving a range on first use of a known group.</summary>
        /// <param name="groupOctets">Exact UTF-8 group octets.</param>
        /// <param name="groupHash">32-byte group hash used for partition selection.</param>
        /// <param name="cancellationToken">Cancels waiting for reservation after the group exists or is created.</param>
        /// <returns>The live group state with a remaining reserved number, or a thrown reservation failure.</returns>
        /// <remarks>
        /// A newly created group starts with <see cref="GroupAllocatorState.NextArticle"/> equal to 1
        /// and <see cref="GroupAllocatorState.ReservedHigh"/> equal to 0, so reservation is lazy and
        /// activity-driven. Concurrent first-use callers share the winner of <c>GetOrAdd</c>.
        /// </remarks>
        private async Task<GroupAllocatorState> GetOrCreateGroupAsync(
            byte[] groupOctets,
            byte[] groupHash,
            CancellationToken cancellationToken)
        {
            var partition = Partition(groupHash);
            var key = new GroupNameKey(groupOctets);
            if (partition.TryGetValue(key, out var existing))
            {
                await EnsureRangeAsync(existing, cancellationToken).ConfigureAwait(false);
                return existing;
            }

            var created = new GroupAllocatorState
            {
                GroupHash = groupHash,
                GroupOctets = groupOctets,
                ReservedHigh = 0,
                AllocatedHigh = 0,
                PublishedHigh = 0,
                AvailableHigh = 0,
                NextAllocationGeneration = 1,
                AvailabilityVersion = 0,
                NextArticle = 1,
                NextRangeSize = _options.RangeSizeOrdinary,
                OwnerGeneration = _lease.Generation,
                UpdatedUnixMs = _timeProvider.GetUtcNow().ToUnixTimeMilliseconds(),
                LastCheckpointAllocatedHigh = 0,
                AllocationWindowStartUnixMs = _timeProvider.GetUtcNow().ToUnixTimeMilliseconds(),
            };
            var stored = partition.GetOrAdd(key, created);
            await EnsureRangeAsync(stored, cancellationToken).ConfigureAwait(false);
            return stored;
        }

        /// <summary>Ensures the group has a remaining reserved number, waiting for reservation when exhausted.</summary>
        /// <param name="state">The live group state.</param>
        /// <param name="cancellationToken">Cancels the wait for the shared reservation task.</param>
        /// <returns>A task that completes when a remaining reserved number exists.</returns>
        /// <exception cref="InvalidOperationException">Reservation completed without installing a remaining reserved number.</exception>
        private async Task EnsureRangeAsync(GroupAllocatorState state, CancellationToken cancellationToken)
        {
            Task? wait;
            lock (state.Gate)
            {
                if (state.ReservedHigh > 0 && state.NextArticle != 0 && state.NextArticle <= state.ReservedHigh)
                {
                    MaybeStartReplenishment(state);
                    return;
                }

                wait = state.ReservationTask ??= ReserveInitialAsync(state);
            }

            await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
            lock (state.Gate)
            {
                if (state.NextArticle == 0 || state.NextArticle > state.ReservedHigh)
                {
                    throw new InvalidOperationException("Reserved range is unavailable.");
                }
            }
        }

        /// <summary>Starts asynchronous replenishment when remaining reserved numbers are at or below the threshold.</summary>
        /// <param name="state">The group whose remaining range is inspected. The caller must hold <see cref="GroupAllocatorState.Gate"/>.</param>
        private void MaybeStartReplenishment(GroupAllocatorState state)
        {
            if (state.ReservationTask is not null || state.Remaining > _options.RangeReplenishThreshold)
            {
                return;
            }

            state.ReservationTask = ReplenishAsync(state);
        }

        /// <summary>Performs the first or recovery reservation for an exhausted group and rethrows catalogue failures.</summary>
        /// <param name="state">The exhausted group.</param>
        /// <returns>A task that completes when reservation succeeds or fails.</returns>
        /// <remarks>
        /// Catalogue reservation uses <see cref="CancellationToken.None"/>. Failure marks the group
        /// reservation-blocked and rethrows so recovery or first allocation cannot proceed silently.
        /// When the group has never reserved, unprovable numbers below the new range are abandoned.
        /// </remarks>
        private async Task ReserveInitialAsync(GroupAllocatorState state)
        {
            try
            {
                var reservationStart = System.Diagnostics.Stopwatch.GetTimestamp();
                var reserved = await _catalogue.ReserveRangeAsync(
                        _lease,
                        state.GroupOctets,
                        state.GroupHash,
                        SelectRangeSize(state),
                        CancellationToken.None)
                    .ConfigureAwait(false);
                lock (state.Gate)
                {
                    ApplyReservation(state, reserved, abandonUnprovable: state.ReservedHigh == 0);
                    state.ReservationBlocked = false;
                    _blockedGroups.TryRemove(GroupName.Key(state.GroupOctets), out _);
                }

                var elapsed = System.Diagnostics.Stopwatch.GetTimestamp() - reservationStart;
                _metrics?.RecordReservation();
                _metrics?.RecordReservationLatency(elapsed);
                LogReservationCompleted(reserved, elapsed);
            }
            catch (Exception ex)
            {
                lock (state.Gate)
                {
                    state.ReservationBlocked = true;
                    _blockedGroups.TryAdd(GroupName.Key(state.GroupOctets), 0);
                }

                if (_logger is not null)
                {
                    NumberingLogMessages.ReservationFailed(_logger, ex);
                }

                _metrics?.RecordReservationFailure();
                throw;
            }
            finally
            {
                lock (state.Gate)
                {
                    state.ReservationTask = null;
                }
            }
        }

        /// <summary>Advances the reserved high-water while the group still has remaining numbers.</summary>
        /// <param name="state">The group being replenished.</param>
        /// <returns>A task that completes when replenishment succeeds or the failure is recorded.</returns>
        /// <remarks>
        /// Catalogue reservation uses <see cref="CancellationToken.None"/>. Failure is logged and swallowed
        /// so in-flight allocation can continue while numbers remain. The group is marked blocked only
        /// when remaining reserved numbers are already 0.
        /// </remarks>
        private async Task ReplenishAsync(GroupAllocatorState state)
        {
            try
            {
                var reservationStart = System.Diagnostics.Stopwatch.GetTimestamp();
                var reserved = await _catalogue.ReserveRangeAsync(
                        _lease,
                        state.GroupOctets,
                        state.GroupHash,
                        SelectRangeSize(state),
                        CancellationToken.None)
                    .ConfigureAwait(false);
                lock (state.Gate)
                {
                    ApplyReservation(state, reserved, abandonUnprovable: false);
                    state.ReservationBlocked = false;
                    _blockedGroups.TryRemove(GroupName.Key(state.GroupOctets), out _);
                }

                var elapsed = System.Diagnostics.Stopwatch.GetTimestamp() - reservationStart;
                _metrics?.RecordReservation();
                _metrics?.RecordReservationLatency(elapsed);
                LogReservationCompleted(reserved, elapsed);
            }
            catch (Exception ex)
            {
                lock (state.Gate)
                {
                    if (state.Remaining == 0)
                    {
                        state.ReservationBlocked = true;
                        _blockedGroups.TryAdd(GroupName.Key(state.GroupOctets), 0);
                    }
                }

                if (_logger is not null)
                {
                    NumberingLogMessages.ReservationFailed(_logger, ex);
                }

                _metrics?.RecordReservationFailure();
            }
            finally
            {
                lock (state.Gate)
                {
                    state.ReservationTask = null;
                }
            }
        }

        /// <summary>Installs a catalogue reservation into in-memory cursors.</summary>
        /// <param name="state">The group whose reservation counters are updated. The caller must hold the group gate.</param>
        /// <param name="reserved">The durable checkpoint returned by range reservation.</param>
        /// <param name="abandonUnprovable">
        /// When <see langword="true"/>, or when the in-memory reserved high-water is still 0,
        /// the cursor is moved to the low end of the new range and any unprovable gap below that
        /// range is left as allocated high-water. Article 0 is never used as the first cursor.
        /// </param>
        private static void ApplyReservation(GroupAllocatorState state, AllocatorCheckpoint reserved, bool abandonUnprovable)
        {
            if (abandonUnprovable || state.ReservedHigh == 0)
            {
                var rangeLow = reserved.ReservedHigh - reserved.NextRangeSize + 1;
                state.NextArticle = rangeLow == 0 ? 1 : rangeLow;
                if (state.AllocatedHigh < rangeLow - (rangeLow == 0UL ? 0UL : 1UL) && reserved.ReservedHigh > reserved.NextRangeSize)
                {
                    state.AllocatedHigh = reserved.ReservedHigh - reserved.NextRangeSize;
                }
            }

            state.ReservedHigh = reserved.ReservedHigh;
            state.NextRangeSize = reserved.NextRangeSize;
            if (reserved.NextAllocationGeneration > state.NextAllocationGeneration)
            {
                state.NextAllocationGeneration = reserved.NextAllocationGeneration;
            }
        }

        /// <summary>Selects the next reservation size from the group's recent allocation rate.</summary>
        /// <param name="state">The group whose allocation count and window start are measured.</param>
        /// <returns>
        /// The very-busy, busy, or moderate configured size when the measured rate meets those thresholds;
        /// otherwise at least the ordinary size, preserving a larger previous <see cref="GroupAllocatorState.NextRangeSize"/>.
        /// </returns>
        private ulong SelectRangeSize(GroupAllocatorState state)
        {
            var elapsedMs = Math.Max(1, _timeProvider.GetUtcNow().ToUnixTimeMilliseconds() - state.AllocationWindowStartUnixMs);
            var rate = state.AllocationCount * 1000d / elapsedMs;
            if (rate >= 2_000)
            {
                return _options.RangeSizeVeryBusy;
            }

            if (rate >= 500)
            {
                return _options.RangeSizeBusy;
            }

            if (rate >= 100)
            {
                return _options.RangeSizeModerate;
            }

            return state.NextRangeSize == 0 ? _options.RangeSizeOrdinary : Math.Max(state.NextRangeSize, _options.RangeSizeOrdinary);
        }

        /// <summary>Selects the partition dictionary for a group hash.</summary>
        /// <param name="groupHash">32-byte group hash. The first hash byte chooses the partition.</param>
        /// <returns>The concurrent dictionary that owns this group's in-memory state.</returns>
        private ConcurrentDictionary<GroupNameKey, GroupAllocatorState> Partition(ReadOnlySpan<byte> groupHash)
        {
            var index = _partitions.Length == 256 ? groupHash[0] : groupHash[0] % _partitions.Length;
            return _partitions[index];
        }

        /// <summary>Classifies live identities for the collapsed group list before allocation locks are taken.</summary>
        /// <param name="groups">Collapsed exact group octets.</param>
        /// <param name="messageIdOctets">Exact Message-ID octets.</param>
        /// <returns>
        /// A probe that reports unknown groups, identity-octet collisions, a complete live duplicate set,
        /// a partial live set, or a miss that requires allocation.
        /// </returns>
        private IdentityProbe ProbeLiveIdentities(List<byte[]> groups, ReadOnlySpan<byte> messageIdOctets)
        {
            var live = new List<AllocationRecord>(groups.Count);
            var allLive = true;
            var anyLive = false;
            Span<byte> messageIdHash = stackalloc byte[NumberingLimits.HashLength];
            NumberingIdentity.HashMessageId(messageIdOctets, messageIdHash);
            Span<byte> groupHash = stackalloc byte[NumberingLimits.HashLength];
            Span<byte> identity = stackalloc byte[NumberingLimits.IdentityLength];
            foreach (var group in groups)
            {
                if (!_catalogue.ContainsKnownGroup(group))
                {
                    return IdentityProbe.Reject("Newsgroup is not present in nntpgroups.");
                }

                NumberingIdentity.HashGroup(group, groupHash);
                NumberingIdentity.WriteIdentity(groupHash, messageIdHash, identity);
                if (_identities.TryGet(identity, group, messageIdOctets, out var existing))
                {
                    anyLive = true;
                    live.Add(existing!);
                }
                else
                {
                    allLive = false;
                }
            }

            return new IdentityProbe(live, allLive, anyLive, false, null);
        }

        /// <summary>Removes duplicate group names using exact octet comparison and preserves first-seen order.</summary>
        /// <param name="groupOctets">Group octets named by the article.</param>
        /// <returns>The collapsed group list. Empty when the article named no group.</returns>
        private static List<byte[]> CollapseGroups(IReadOnlyList<byte[]> groupOctets)
        {
            var groups = new List<byte[]>(groupOctets.Count);
            foreach (var group in groupOctets)
            {
                var duplicate = false;
                foreach (var existing in groups)
                {
                    if (existing.AsSpan().SequenceEqual(group))
                    {
                        duplicate = true;
                        break;
                    }
                }

                if (!duplicate)
                {
                    groups.Add(group);
                }
            }

            return groups;
        }

        /// <summary>Builds a permanent reject batch.</summary>
        /// <param name="reason">Operator-visible reject reason.</param>
        /// <returns>A rejected batch with no allocations.</returns>
        private static AllocationBatch Reject(string reason) =>
            new()
            {
                Allocations = [],
                Duplicate = false,
                Rejected = true,
                Unsettled = false,
                RejectReason = reason,
            };

        /// <summary>Logs a completed reservation when a logger is present.</summary>
        /// <param name="reserved">The durable reservation checkpoint used to compute the range bounds.</param>
        /// <param name="elapsedTicks">Stopwatch ticks covering the catalogue reservation.</param>
        private void LogReservationCompleted(AllocatorCheckpoint reserved, long elapsedTicks)
        {
            if (_logger is null)
            {
                return;
            }

            var rangeLow = reserved.ReservedHigh - reserved.NextRangeSize + 1;
            NumberingLogMessages.ReservationCompleted(
                _logger,
                rangeLow,
                reserved.ReservedHigh,
                (long)(elapsedTicks * 1000.0 / System.Diagnostics.Stopwatch.Frequency));
        }

        /// <summary>Builds an unsettled batch that the runtime nacks for retry.</summary>
        /// <param name="reason">Operator-visible unsettled reason.</param>
        /// <returns>An unsettled batch with no allocations.</returns>
        private static AllocationBatch Unsettled(string reason) =>
            new()
            {
                Allocations = [],
                Duplicate = false,
                Rejected = false,
                Unsettled = true,
                RejectReason = reason,
            };

        /// <summary>Result of probing live identities before allocation locks are taken.</summary>
        /// <param name="Live">Live allocations found for the requested memberships.</param>
        /// <param name="AllLive">Whether every membership was a live duplicate.</param>
        /// <param name="AnyLive">Whether at least one membership was live.</param>
        /// <param name="Rejected">Whether the article must be permanently rejected.</param>
        /// <param name="RejectReason">Reject reason when <paramref name="Rejected"/> is true.</param>
        private readonly record struct IdentityProbe(
            List<AllocationRecord> Live,
            bool AllLive,
            bool AnyLive,
            bool Rejected,
            string? RejectReason)
        {
            /// <summary>Creates a rejected probe.</summary>
            /// <param name="reason">Operator-visible reject reason.</param>
            /// <returns>A rejected probe with no live allocations.</returns>
            internal static IdentityProbe Reject(string reason) => new([], false, false, true, reason);
        }

        /// <summary>Ordinal byte comparer used to lock cross-post groups in hash order.</summary>
        private sealed class ByteArrayComparer : IComparer<byte[]>
        {
            /// <summary>Shared comparer instance.</summary>
            internal static ByteArrayComparer Instance { get; } = new();

            /// <summary>Compares two hash arrays by unsigned octet order. Null sorts before non-null.</summary>
            /// <param name="x">Left hash.</param>
            /// <param name="y">Right hash.</param>
            /// <returns>A negative, zero, or positive comparison result.</returns>
            public int Compare(byte[]? x, byte[]? y)
            {
                if (ReferenceEquals(x, y))
                {
                    return 0;
                }

                if (x is null)
                {
                    return -1;
                }

                if (y is null)
                {
                    return 1;
                }

                return x.AsSpan().SequenceCompareTo(y.AsSpan());
            }
        }
    }

    /// <summary>Background snapshot of reserved-range capacity across active allocator groups.</summary>
    /// <param name="MinRemaining">Smallest remaining reserved article-number count, or 0 when no group is active.</param>
    /// <param name="BlockedGroups">Groups currently marked reservation-blocked.</param>
    /// <param name="ExhaustedGroups">Active groups with remaining reserved numbers equal to 0.</param>
    /// <param name="ActiveGroups">Groups with in-memory allocator state.</param>
    internal readonly record struct ReservationCapacity(ulong MinRemaining, int BlockedGroups, int ExhaustedGroups, int ActiveGroups);
}

using System.Collections.Concurrent;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Catalogue
{
    /// <summary>In-memory catalogue used by unit tests and isolated allocator tests.</summary>
    /// <remarks>
    /// This catalogue does not open MySQL and does not write <c>nntpgroups</c>.
    /// Reservation still advances an in-memory <c>reserved_high</c> that is not an availability watermark.
    /// Ownership is process-local: <see cref="TakeOwnershipAsync"/> always increments generation and does not
    /// refuse a live previous lease. Cancellation tokens are accepted for the interface and are not observed.
    /// </remarks>
    internal sealed class InMemoryNumberingCatalogue : INumberingCatalogue
    {
        /// <summary>In-memory allocator checkpoints keyed by exact group octets.</summary>
        private readonly ConcurrentDictionary<GroupNameKey, AllocatorCheckpoint> _groups = new(GroupNameKeyComparer.Instance);

        /// <summary>Known-group cache used by allocation.</summary>
        private readonly ConcurrentDictionary<GroupNameKey, byte> _knownGroups = new(GroupNameKeyComparer.Instance);

        /// <summary>Current process-local owner lease.</summary>
        private OwnerLease _lease;

        /// <summary>Process-local lease expiry. Not shared with another process.</summary>
        private DateTimeOffset _leaseUntil;

        /// <summary>Serialises ownership, reservation, and watermark updates.</summary>
        private readonly Lock _gate = new();

        /// <summary>Registers a group name that allocation may use.</summary>
        /// <param name="groupName">UTF-8 group name encoded before insertion into the known-group cache.</param>
        internal void AddGroup(string groupName) => AddGroup(System.Text.Encoding.UTF8.GetBytes(groupName));

        /// <summary>Registers exact group octets that allocation may use.</summary>
        /// <param name="groupOctets">Exact group octets. Comparison is ordinal and does not fold case.</param>
        internal void AddGroup(byte[] groupOctets) => _knownGroups.TryAdd(new GroupNameKey(groupOctets), 0);

        /// <summary>Completes immediately. This catalogue has no schema to create.</summary>
        /// <param name="cancellationToken">Accepted for the interface and not observed.</param>
        /// <returns>A completed task.</returns>
        public Task EnsureSchemaAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        /// <summary>Takes process-local ownership and increments generation without checking a previous live lease.</summary>
        /// <param name="instanceId">Process instance identity stored with the lease.</param>
        /// <param name="lease">Requested lease duration from <see cref="DateTimeOffset.UtcNow"/>.</param>
        /// <param name="cancellationToken">Accepted for the interface and not observed.</param>
        /// <returns>The new owner lease, including the incremented generation.</returns>
        public Task<OwnerLease> TakeOwnershipAsync(Guid instanceId, TimeSpan lease, CancellationToken cancellationToken)
        {
            lock (_gate)
            {
                var generation = _lease.Generation + 1;
                _lease = new OwnerLease(instanceId, generation);
                _leaseUntil = DateTimeOffset.UtcNow + lease;
                return Task.FromResult(_lease);
            }
        }

        /// <summary>Renews the current process-local lease when instance identity and generation still match.</summary>
        /// <param name="lease">The lease previously returned by <see cref="TakeOwnershipAsync"/>.</param>
        /// <param name="duration">Renewed lease duration from <see cref="DateTimeOffset.UtcNow"/>.</param>
        /// <param name="cancellationToken">Accepted for the interface and not observed.</param>
        /// <returns><see langword="true"/> when the stored lease still equals <paramref name="lease"/>; otherwise <see langword="false"/>.</returns>
        public Task<bool> TryRenewLeaseAsync(OwnerLease lease, TimeSpan duration, CancellationToken cancellationToken)
        {
            lock (_gate)
            {
                if (_lease != lease)
                {
                    return Task.FromResult(false);
                }

                _leaseUntil = DateTimeOffset.UtcNow + duration;
                return Task.FromResult(true);
            }
        }

        /// <summary>Expires the process-local lease when it still matches.</summary>
        /// <param name="lease">The lease to release.</param>
        /// <param name="cancellationToken">Accepted for the interface and not observed.</param>
        /// <returns><see langword="true"/> when the matching lease was expired; otherwise <see langword="false"/>.</returns>
        public Task<bool> ReleaseOwnershipAsync(OwnerLease lease, CancellationToken cancellationToken)
        {
            lock (_gate)
            {
                if (_lease != lease)
                {
                    return Task.FromResult(false);
                }

                _leaseUntil = DateTimeOffset.UtcNow.AddSeconds(-1);
                return Task.FromResult(true);
            }
        }

        /// <summary>Returns whether the stored lease still matches and has not expired.</summary>
        /// <param name="lease">The lease to verify.</param>
        /// <param name="cancellationToken">Accepted for the interface and not observed.</param>
        /// <returns>
        /// <see langword="true"/> when the stored lease equals <paramref name="lease"/> and
        /// <see cref="DateTimeOffset.UtcNow"/> is at or before the lease expiry; otherwise <see langword="false"/>.
        /// </returns>
        public Task<bool> HoldsOwnershipAsync(OwnerLease lease, CancellationToken cancellationToken)
        {
            lock (_gate)
            {
                return Task.FromResult(_lease == lease && DateTimeOffset.UtcNow <= _leaseUntil);
            }
        }

        /// <summary>Completes immediately. Known groups are registered by <see cref="AddGroup(byte[])"/>.</summary>
        /// <param name="cancellationToken">Accepted for the interface and not observed.</param>
        /// <returns>A completed task.</returns>
        public Task RefreshKnownGroupsAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        /// <summary>Returns whether the in-memory catalogue contains the exact group octets.</summary>
        /// <param name="groupOctets">Exact group octets.</param>
        /// <returns><see langword="true"/> when those exact octets were registered.</returns>
        public bool ContainsKnownGroup(ReadOnlySpan<byte> groupOctets) =>
            _knownGroups.ContainsKey(GroupName.Key(groupOctets));

        /// <summary>Loads every in-memory allocator row as an independent clone.</summary>
        /// <param name="cancellationToken">Accepted for the interface and not observed.</param>
        /// <returns>Cloned checkpoints for every group that has reserved a range.</returns>
        public Task<IReadOnlyList<AllocatorCheckpoint>> LoadAllCheckpointsAsync(CancellationToken cancellationToken)
        {
            lock (_gate)
            {
                IReadOnlyList<AllocatorCheckpoint> rows = [.. _groups.Values.Select(Clone)];
                return Task.FromResult(rows);
            }
        }

        /// <summary>Loads allocator state for a group, or null when none exists.</summary>
        /// <param name="groupOctets">Exact group octets.</param>
        /// <param name="cancellationToken">Accepted for the interface and not observed.</param>
        /// <returns>A clone of the in-memory checkpoint, or <see langword="null"/> when the group has never reserved.</returns>
        public Task<AllocatorCheckpoint?> TryGetCheckpointAsync(ReadOnlyMemory<byte> groupOctets, CancellationToken cancellationToken)
        {
            _groups.TryGetValue(GroupName.Key(groupOctets.Span), out var checkpoint);
            return Task.FromResult(checkpoint is null ? null : Clone(checkpoint));
        }

        /// <summary>Advances in-memory <c>reserved_high</c> for one group under the current owner fence.</summary>
        /// <param name="lease">The current owner lease. A mismatched generation fails the write.</param>
        /// <param name="groupOctets">Exact group octets. The group must already be registered.</param>
        /// <param name="groupHash">Group hash stored with a first reservation.</param>
        /// <param name="rangeSize">Requested reservation size added to <c>reserved_high</c>.</param>
        /// <param name="cancellationToken">Accepted for the interface and not observed.</param>
        /// <returns>A clone of the checkpoint after reservation.</returns>
        /// <exception cref="InvalidOperationException">The owner lease does not match, or the group is not registered.</exception>
        public Task<AllocatorCheckpoint> ReserveRangeAsync(
            OwnerLease lease,
            ReadOnlyMemory<byte> groupOctets,
            ReadOnlyMemory<byte> groupHash,
            ulong rangeSize,
            CancellationToken cancellationToken) =>
            ReserveOneAsync(lease, new ReservationRequest(groupOctets.ToArray(), groupHash.ToArray(), rangeSize));

        /// <summary>Reserves each requested group sequentially under the catalogue lock. This is not a MySQL transaction.</summary>
        /// <param name="lease">The current owner lease.</param>
        /// <param name="requests">Per-group reservation requests, applied in list order.</param>
        /// <param name="cancellationToken">Accepted for the interface and not observed.</param>
        /// <returns>Checkpoints in request order after each group's in-memory <c>reserved_high</c> has advanced.</returns>
        /// <exception cref="InvalidOperationException">The owner lease does not match, or a requested group is not registered.</exception>
        public async Task<IReadOnlyList<AllocatorCheckpoint>> ReserveRangesAsync(
            OwnerLease lease,
            IReadOnlyList<ReservationRequest> requests,
            CancellationToken cancellationToken)
        {
            var results = new List<AllocatorCheckpoint>(requests.Count);
            foreach (var request in requests)
            {
                results.Add(await ReserveOneAsync(lease, request).ConfigureAwait(false));
            }

            return results;
        }

        /// <summary>Stores a cloned checkpoint under the current owner fence. Does not write <c>nntpgroups</c>.</summary>
        /// <param name="lease">The current owner lease. A mismatched generation fails the write.</param>
        /// <param name="checkpoint">The checkpoint to clone into the in-memory catalogue, including its reserved high-water.</param>
        /// <param name="cancellationToken">Accepted for the interface and not observed.</param>
        /// <returns>A completed task.</returns>
        /// <exception cref="InvalidOperationException">The owner lease does not match.</exception>
        public Task WriteAvailabilityAsync(OwnerLease lease, AllocatorCheckpoint checkpoint, CancellationToken cancellationToken)
        {
            lock (_gate)
            {
                if (_lease != lease)
                {
                    throw new InvalidOperationException("Owner generation mismatch.");
                }

                _groups[GroupName.Key(checkpoint.GroupOctets)] = Clone(checkpoint);
                return Task.CompletedTask;
            }
        }

        /// <summary>Completes immediately. This catalogue does not write MySQL <c>count_high</c>.</summary>
        /// <param name="cancellationToken">Accepted for the interface and not observed.</param>
        /// <returns>A completed task.</returns>
        public Task RewriteAvailabilityWatermarksAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        /// <summary>Advances one group's in-memory reservation after fencing and known-group checks.</summary>
        /// <param name="lease">The current owner lease.</param>
        /// <param name="request">The reservation request.</param>
        /// <returns>A clone of the checkpoint after <c>reserved_high</c> has advanced by <see cref="ReservationRequest.RangeSize"/>.</returns>
        /// <exception cref="InvalidOperationException">The owner lease does not match, or the group is not registered.</exception>
        private Task<AllocatorCheckpoint> ReserveOneAsync(OwnerLease lease, ReservationRequest request)
        {
            lock (_gate)
            {
                if (_lease != lease)
                {
                    throw new InvalidOperationException("Owner generation mismatch.");
                }

                if (!ContainsKnownGroup(request.GroupOctets))
                {
                    throw new InvalidOperationException("Newsgroup is not present in nntpgroups.");
                }

                var key = new GroupNameKey(request.GroupOctets);
                if (!_groups.TryGetValue(key, out var checkpoint))
                {
                    checkpoint = new AllocatorCheckpoint
                    {
                        GroupOctets = request.GroupOctets,
                        GroupHash = request.GroupHash,
                        ReservedHigh = 0,
                        AllocatedHigh = 0,
                        PublishedHigh = 0,
                        AvailableHigh = 0,
                        NextAllocationGeneration = 1,
                        AvailabilityVersion = 0,
                        NextRangeSize = request.RangeSize,
                    };
                    _groups[key] = checkpoint;
                }

                checkpoint.ReservedHigh += request.RangeSize;
                checkpoint.NextRangeSize = request.RangeSize;
                return Task.FromResult(Clone(checkpoint));
            }
        }

        /// <summary>Copies a checkpoint and its octet arrays so callers cannot mutate stored catalogue state.</summary>
        /// <param name="source">The stored checkpoint.</param>
        /// <returns>An independent clone.</returns>
        private static AllocatorCheckpoint Clone(AllocatorCheckpoint source) =>
            new()
            {
                GroupOctets = (byte[])source.GroupOctets.Clone(),
                GroupHash = (byte[])source.GroupHash.Clone(),
                ReservedHigh = source.ReservedHigh,
                AllocatedHigh = source.AllocatedHigh,
                PublishedHigh = source.PublishedHigh,
                AvailableHigh = source.AvailableHigh,
                NextAllocationGeneration = source.NextAllocationGeneration,
                AvailabilityVersion = source.AvailabilityVersion,
                NextRangeSize = source.NextRangeSize,
            };
    }
}

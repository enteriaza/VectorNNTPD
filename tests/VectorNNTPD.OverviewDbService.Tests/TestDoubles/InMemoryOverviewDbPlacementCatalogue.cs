using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Tests.TestDoubles
{
    /// <summary>
    /// In-process placement catalogue for host lifecycle tests. Database guarantees are proven separately against MySQL.
    /// </summary>
    internal sealed class InMemoryOverviewDbPlacementCatalogue : IOverviewDbPlacementCatalogue
    {
        private readonly State _state;

        public InMemoryOverviewDbPlacementCatalogue(int localServerId)
            : this(new State(), localServerId)
        {
            SeedLocatorMap(localServerId);
        }

        private InMemoryOverviewDbPlacementCatalogue(State state, int localServerId)
        {
            _state = state;
            LocalServerId = localServerId;
        }

        public int LocalServerId { get; }

        public bool Unavailable
        {
            get => Volatile.Read(ref _state.Unavailable) == 1;
            set => Volatile.Write(ref _state.Unavailable, value ? 1 : 0);
        }

        public int SchemaVersion
        {
            get => _state.SchemaVersion;
            set => _state.SchemaVersion = value;
        }

        /// <summary>Returns a catalogue facade over the same placement rows with a different local server identity.</summary>
        public InMemoryOverviewDbPlacementCatalogue ForServer(int localServerId) => new(_state, localServerId);

        /// <summary>Marks a newsgroup exhausted and clears the current grant so the next allocation fails closed.</summary>
        public void MarkAllocationExhausted(ulong newsgroupId)
        {
            lock (_state.Gate)
            {
                var group = _state.Newsgroups[newsgroupId];
                _state.Newsgroups[newsgroupId] = group with
                {
                    NextUnallocated = 0,
                    AllocationExhausted = true,
                };
                if (group.TailPartitionId is { } partitionId && _state.Partitions.TryGetValue(partitionId, out var partition))
                {
                    _state.Partitions[partitionId] = partition with
                    {
                        GrantId = null,
                        GrantLow = null,
                        GrantHigh = null,
                    };
                }
            }
        }

        /// <summary>When true, the next shard-fence confirm fails closed.</summary>
        public bool FailNextShardConfirmHeld { get; set; }

        /// <summary>Number of shard-fence confirmations observed by this catalogue.</summary>
        public int ShardConfirmHeldCount { get; set; }

        /// <summary>When greater than zero, the matching shard-fence confirm fails closed.</summary>
        public int FailShardConfirmHeldOnCount { get; set; }

        /// <summary>Number of partition append-fence acquisitions observed by this catalogue.</summary>
        public int AppendFenceAcquisitions { get; private set; }

        /// <summary>Number of live grant confirmations observed by this catalogue.</summary>
        public int EnsureGrantCount { get; private set; }

        /// <summary>When greater than zero, the matching append-fence acquisition fails closed.</summary>
        public int FailAppendFenceOnCount { get; set; }

        public Task VerifySchemaAsync(CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            if (SchemaVersion != OverviewDbPlacementLimits.SchemaVersion)
            {
                throw new OverviewDbPlacementException("OverviewDB placement catalogue schema version is not supported.");
            }

            return Task.CompletedTask;
        }

        public Task<OverviewDbServerRecord> EnsureLocalServerAsync(string endpoint, CancellationToken cancellationToken = default) =>
            EnsureLocalServerAsync(endpoint, locatorEndpoint: string.Empty, cancellationToken);

        public Task<OverviewDbServerRecord> EnsureLocalServerAsync(
            string endpoint,
            string locatorEndpoint,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                _state.Servers[LocalServerId] = endpoint;
                if (!string.IsNullOrWhiteSpace(locatorEndpoint))
                {
                    _state.LocatorEndpoints[LocalServerId] = locatorEndpoint;
                }
            }

            _state.LocatorEndpoints.TryGetValue(LocalServerId, out var recorded);
            return Task.FromResult(new OverviewDbServerRecord(LocalServerId, endpoint, recorded));
        }

        public Task<OverviewDbServerRecord> GetServerAsync(int serverId, CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                if (!_state.Servers.TryGetValue(serverId, out var endpoint))
                {
                    throw new OverviewDbPlacementException("OverviewDB server is not present in the placement catalogue.");
                }

                _state.LocatorEndpoints.TryGetValue(serverId, out var locatorEndpoint);
                return Task.FromResult(new OverviewDbServerRecord(serverId, endpoint, locatorEndpoint));
            }
        }

        public Task<OverviewDbPartitionRecord> GetPartitionAsync(ulong partitionId, CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                return Task.FromResult(RequirePartition(partitionId));
            }
        }

        public Task<OverviewDbNewsgroupRecord> GetNewsgroupAsync(ulong newsgroupId, CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                if (!_state.Newsgroups.TryGetValue(newsgroupId, out var group))
                {
                    throw new OverviewDbPlacementException("Newsgroup is not present in the placement catalogue.");
                }

                return Task.FromResult(group);
            }
        }

        public Task<OverviewDbNewsgroupRecord> GetNewsgroupByNameAsync(ReadOnlyMemory<byte> name, CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            var key = Convert.ToHexString(name.Span);
            lock (_state.Gate)
            {
                if (!_state.Names.TryGetValue(key, out var id))
                {
                    id = (ulong)_state.Names.Count + 1UL;
                    var partitionId = id;
                    EnsurePartitionUnlocked(partitionId, id);
                    var created = new OverviewDbNewsgroupRecord(id, name.ToArray(), partitionId, 1, false, 16);
                    _state.Newsgroups[id] = created;
                    _state.Names[key] = id;
                    return Task.FromResult(created);
                }

                return Task.FromResult(_state.Newsgroups[id]);
            }
        }

        public Task<OverviewDbPartitionRecord> CreateNewsgroupWithTailAsync(
            ulong newsgroupId,
            ReadOnlyMemory<byte> name,
            ulong partitionId,
            ulong grantSize,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                EnsurePartitionUnlocked(partitionId, newsgroupId);
                var group = new OverviewDbNewsgroupRecord(newsgroupId, name.ToArray(), partitionId, 1, false, grantSize);
                _state.Newsgroups[newsgroupId] = group;
                _state.Names[Convert.ToHexString(name.Span)] = newsgroupId;
                return Task.FromResult(_state.Partitions[partitionId]);
            }
        }

        public Task<OverviewDbPartitionRecord> EnsureLocalOwnerAsync(ulong partitionId, CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                EnsurePartitionUnlocked(partitionId, partitionId);
                var partition = _state.Partitions[partitionId];
                if (partition.ServerId != LocalServerId
                    || partition.State is not (OverviewDbPartitionState.Open
                        or OverviewDbPartitionState.Sealed
                        or OverviewDbPartitionState.Creating))
                {
                    throw new OverviewDbPlacementException("Local server is not the recorded partition owner.");
                }

                return Task.FromResult(partition);
            }
        }

        public async Task<IOverviewDbAppendFence> AcquireAppendFenceAsync(
            ulong partitionId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            var fence = GetFence(partitionId);
            await fence.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                ThrowIfUnavailable();
                AppendFenceAcquisitions++;
                if (FailAppendFenceOnCount > 0 && AppendFenceAcquisitions == FailAppendFenceOnCount)
                {
                    throw new OverviewDbPlacementException("Partition append fence was lost.");
                }

                lock (_state.Gate)
                {
                    var partition = RequirePartition(partitionId);
                    if (partition.ServerId != LocalServerId
                        || partition.Generation != expectedGeneration
                        || partition.State is not (OverviewDbPartitionState.Open or OverviewDbPartitionState.Sealed))
                    {
                        throw new OverviewDbPlacementException("Partition generation does not match the live catalogue.");
                    }

                    if (partition.DrainState == OverviewDbDrainState.Complete)
                    {
                        throw new OverviewDbPlacementException(
                            "Sealed partition drain is complete. Further ingest is rejected.");
                    }

                    return new MemoryFence(this, fence, partition);
                }
            }
            catch
            {
                fence.Release();
                throw;
            }
        }

        public Task<OverviewDbGrantRecord> EnsureGrantAsync(
            ulong newsgroupId,
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            EnsureGrantCount++;
            lock (_state.Gate)
            {
                var partition = RequirePartition(partitionId);
                if (partition.GrantId is { } grantId
                    && partition.GrantLow is { } low
                    && partition.GrantHigh is { } high
                    && partition.NextArticleNumber >= low
                    && partition.NextArticleNumber <= high)
                {
                    return Task.FromResult(_state.Grants[grantId]);
                }

                if (partition.State == OverviewDbPartitionState.Sealed)
                {
                    throw new OverviewDbPlacementException(
                        "Sealed partition cannot receive a new article-number grant. Drain uses only the remaining grant.");
                }

                var group = _state.Newsgroups[newsgroupId];
                OverviewDbUnsigned64.ComputeGrantRange(
                    group.NextUnallocated,
                    group.GrantSize,
                    group.AllocationExhausted,
                    out var grantLow,
                    out var grantHigh,
                    out var nextAfter,
                    out var exhausted);
                var grant = new OverviewDbGrantRecord(_state.NextGrantId++, newsgroupId, partitionId, generation, grantLow, grantHigh);
                _state.Grants[grant.GrantId] = grant;
                _state.Newsgroups[newsgroupId] = group with
                {
                    NextUnallocated = nextAfter,
                    AllocationExhausted = exhausted,
                };
                _state.Partitions[partitionId] = partition with
                {
                    GrantId = grant.GrantId,
                    GrantLow = grantLow,
                    GrantHigh = grantHigh,
                    NextArticleNumber = grantLow,
                };
                return Task.FromResult(grant);
            }
        }

        public Task PersistNextArticleNumberAsync(
            ulong partitionId,
            ulong generation,
            ulong nextArticleNumber,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                var partition = RequirePartition(partitionId);
                if (partition.Generation != generation)
                {
                    throw new OverviewDbPlacementException("Grant consumption was rejected.");
                }

                _state.Partitions[partitionId] = partition with { NextArticleNumber = nextArticleNumber };
                return Task.CompletedTask;
            }
        }

        public async Task<OverviewDbPartitionRecord> TransitionOwnershipAsync(
            ulong partitionId,
            ulong expectedGeneration,
            int newServerId,
            OverviewDbPartitionState newState,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            var fence = GetFence(partitionId);
            await fence.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                lock (_state.Gate)
                {
                    var partition = RequirePartition(partitionId);
                    if (partition.Generation != expectedGeneration)
                    {
                        throw new OverviewDbPlacementException("Ownership transition observed a stale generation.");
                    }

                    if (partition.State == OverviewDbPartitionState.Sealed
                        && newState == OverviewDbPartitionState.Open)
                    {
                        throw new OverviewDbPlacementException("A sealed partition cannot be reopened for ingest.");
                    }

                    if (newState == OverviewDbPartitionState.Sealed
                        && partition.State != OverviewDbPartitionState.Open)
                    {
                        throw new OverviewDbPlacementException("Only an Open partition may be sealed.");
                    }

                    var drainState = newState == OverviewDbPartitionState.Sealed
                        ? OverviewDbDrainState.Draining
                        : newState == OverviewDbPartitionState.Open
                            ? OverviewDbDrainState.None
                            : partition.DrainState;
                    var updated = partition with
                    {
                        Generation = expectedGeneration + 1UL,
                        ServerId = newServerId,
                        State = newState,
                        DrainState = drainState,
                    };
                    _state.Partitions[partitionId] = updated;
                    return updated;
                }
            }
            finally
            {
                fence.Release();
            }
        }

        public async Task<ulong> AssignProducerSequenceAsync(
            ulong partitionId,
            ulong producerId,
            ulong producerSeq,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            if (partitionId == 0 || producerId == 0 || producerSeq == 0 || generation == 0)
            {
                throw new OverviewDbPlacementException("Producer sequence assignment requires non-zero identity values.");
            }

            var fence = GetFence(partitionId);
            await fence.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                lock (_state.Gate)
                {
                    var partition = RequirePartition(partitionId);
                    var key = (partitionId, producerId);
                    _state.Streams.TryGetValue(key, out var lastAssigned);
                    if (lastAssigned != 0 && producerSeq <= lastAssigned)
                    {
                        return lastAssigned;
                    }

                    if (partition.State != OverviewDbPartitionState.Open
                        || partition.DrainState != OverviewDbDrainState.None)
                    {
                        throw new OverviewDbPlacementException(
                            "A new producer sequence cannot be assigned after the partition is sealed.");
                    }

                    if (partition.Generation != generation)
                    {
                        throw new OverviewDbPlacementException("Producer sequence assignment observed a stale generation.");
                    }

                    var expected = lastAssigned == 0 ? 1UL : lastAssigned + 1UL;
                    if (producerSeq != expected)
                    {
                        throw new OverviewDbPlacementException(
                            "Producer sequence assignment is not the next sequence on this stream.");
                    }

                    _state.Streams[key] = producerSeq;
                    return producerSeq;
                }
            }
            finally
            {
                fence.Release();
            }
        }

        public Task<OverviewDbProducerStreamRecord[]> GetProducerStreamsAsync(
            ulong partitionId,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                var streams = new List<OverviewDbProducerStreamRecord>();
                foreach (var pair in _state.Streams)
                {
                    if (pair.Key.PartitionId == partitionId)
                    {
                        streams.Add(new OverviewDbProducerStreamRecord(partitionId, pair.Key.ProducerId, pair.Value));
                    }
                }

                streams.Sort(static (left, right) => left.ProducerId.CompareTo(right.ProducerId));
                return Task.FromResult(streams.ToArray());
            }
        }

        public async Task<OverviewDbPartitionRecord> TryCompleteDrainAsync(
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            var fence = GetFence(partitionId);
            await fence.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                return await MarkDrainCompleteAsync(partitionId, generation, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                fence.Release();
            }
        }

        public Task<OverviewDbPartitionRecord> MarkDrainCompleteAsync(
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                var partition = RequirePartition(partitionId);
                if (partition.Generation != generation)
                {
                    throw new OverviewDbPlacementException("Drain completion observed a stale owner or generation.");
                }

                if (partition.State != OverviewDbPartitionState.Sealed)
                {
                    throw new OverviewDbPlacementException("Drain completion requires a sealed partition.");
                }

                if (partition.DrainState == OverviewDbDrainState.Complete)
                {
                    return Task.FromResult(partition);
                }

                var updated = partition with { DrainState = OverviewDbDrainState.Complete };
                _state.Partitions[partitionId] = updated;
                return Task.FromResult(updated);
            }
        }

        public Task<OverviewDbPartitionRecord?> TryGetReplacementTailAsync(
            ulong previousPartitionId,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                if (!_state.Successors.TryGetValue(previousPartitionId, out var replacementId))
                {
                    return Task.FromResult<OverviewDbPartitionRecord?>(null);
                }

                return Task.FromResult<OverviewDbPartitionRecord?>(RequirePartition(replacementId));
            }
        }

        public Task<OverviewDbPartitionRecord[]> ListPartitionsAsync(CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                var rows = _state.Partitions.Values.OrderBy(static partition => partition.PartitionId).ToArray();
                return Task.FromResult(rows);
            }
        }

        public Task<OverviewDbLocatorShardRecord[]> ListLocatorShardsAsync(CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                return Task.FromResult(_state.Shards.Values.OrderBy(static shard => shard.ShardId).ToArray());
            }
        }

        public Task<OverviewDbLocatorShardRecord[]> ListLocallyOwnedLocatorShardsAsync(
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                return Task.FromResult(
                    _state.Shards.Values.Where(shard => shard.ServerId == LocalServerId)
                        .OrderBy(static shard => shard.ShardId)
                        .ToArray());
            }
        }

        public Task<OverviewDbLocatorShardRecord> GetLocatorShardAsync(
            ulong shardId,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                return Task.FromResult(RequireShard(shardId));
            }
        }

        public Task<ulong> GetLocatorBucketShardAsync(ushort bucketId, CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                if (!_state.Buckets.TryGetValue(bucketId, out var shardId))
                {
                    throw new OverviewDbPlacementException("Locator bucket mapping is missing. Writes fail closed.");
                }

                return Task.FromResult(shardId);
            }
        }

        public Task<IOverviewDbShardFence> AcquireShardFenceAsync(
            ulong shardId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default) =>
            AcquireShardFenceCoreAsync(shardId, expectedGeneration, requireWritable: true, cancellationToken);

        public Task<IOverviewDbShardFence> AcquireShardControlFenceAsync(
            ulong shardId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default) =>
            AcquireShardFenceCoreAsync(shardId, expectedGeneration, requireWritable: false, cancellationToken);

        public async Task<OverviewDbLocatorShardRecord> MarkLocatorShardStoreInitializedAsync(
            ulong shardId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default)
        {
            await using var fence = await AcquireShardControlFenceAsync(shardId, expectedGeneration, cancellationToken)
                .ConfigureAwait(false);
            lock (_state.Gate)
            {
                var shard = RequireShard(shardId);
                if (shard.ServerId != LocalServerId || shard.Generation != expectedGeneration)
                {
                    throw new OverviewDbPlacementException("Locator shard store initialisation was rejected.");
                }

                var updated = shard with { StoreInitialized = true };
                _state.Shards[shardId] = updated;
                return updated;
            }
        }

        public async Task<OverviewDbLocatorShardRecord> MarkLocatorShardUnavailableAsync(
            ulong shardId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default)
        {
            await using var fence = await AcquireShardControlFenceAsync(shardId, expectedGeneration, cancellationToken)
                .ConfigureAwait(false);
            lock (_state.Gate)
            {
                var shard = RequireShard(shardId);
                if (shard.ServerId != LocalServerId || shard.Generation != expectedGeneration)
                {
                    throw new OverviewDbPlacementException("Locator shard Unavailable transition was rejected.");
                }

                var updated = shard with { State = OverviewDbLocatorShardState.Unavailable };
                _state.Shards[shardId] = updated;
                return updated;
            }
        }

        public Task<OverviewDbLocatorMovementRecord?> GetLocatorMovementAsync(
            ulong shardId,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                return Task.FromResult(
                    _state.Movements.Values.Where(movement => movement.ShardId == shardId)
                        .OrderByDescending(static movement => movement.MovementId)
                        .FirstOrDefault());
            }
        }

        public async Task<OverviewDbLocatorMovementRecord> BeginLocatorMovementAsync(
            ulong shardId,
            int destinationServerId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default)
        {
            if (destinationServerId == LocalServerId)
            {
                throw new OverviewDbPlacementException("Locator movement destination is already the local owner.");
            }

            await using var fence = await AcquireShardControlFenceAsync(shardId, expectedGeneration, cancellationToken)
                .ConfigureAwait(false);
            lock (_state.Gate)
            {
                var live = RequireShard(shardId);
                if (live.State != OverviewDbLocatorShardState.Open && live.State != OverviewDbLocatorShardState.Copying)
                {
                    throw new OverviewDbPlacementException("Locator shard is not in a movable state.");
                }

                if (!_state.Servers.ContainsKey(destinationServerId)
                    || !_state.LocatorEndpoints.TryGetValue(destinationServerId, out var endpoint)
                    || string.IsNullOrWhiteSpace(endpoint))
                {
                    throw new OverviewDbPlacementException("Locator movement destination is not registered or eligible.");
                }

                var existing = _state.Movements.Values.Where(movement => movement.ShardId == shardId)
                    .OrderByDescending(static movement => movement.MovementId)
                    .FirstOrDefault();
                if (existing is not null && OverviewDbLocatorMovementPhaseNames.IsUnresolved(existing.Phase)
                    && existing.Phase != OverviewDbLocatorMovementPhase.Failed)
                {
                    if (existing.DestinationServerId == destinationServerId
                        && existing.SourceGeneration == expectedGeneration
                        && existing.SourceServerId == LocalServerId)
                    {
                        return existing;
                    }

                    throw new OverviewDbPlacementException("A locator shard movement is already in progress.");
                }

                var movementId = _state.NextMovementId++;
                var movement = new OverviewDbLocatorMovementRecord(
                    movementId,
                    shardId,
                    LocalServerId,
                    destinationServerId,
                    expectedGeneration,
                    OverviewDbLocatorMovementPhase.Copying,
                    0,
                    0,
                    0);
                _state.Movements[movementId] = movement;
                _state.Shards[shardId] = live with
                {
                    State = OverviewDbLocatorShardState.Copying,
                    DestinationServerId = destinationServerId,
                    MovementSourceGeneration = expectedGeneration,
                };
                return movement;
            }
        }

        public async Task<OverviewDbLocatorMovementRecord> UpdateLocatorMovementAsync(
            ulong movementId,
            OverviewDbLocatorMovementPhase phase,
            ulong sourceLogSeq,
            ulong destinationLogSeq,
            int recordCount,
            CancellationToken cancellationToken = default)
        {
            OverviewDbLocatorMovementRecord current;
            lock (_state.Gate)
            {
                if (!_state.Movements.TryGetValue(movementId, out current!))
                {
                    throw new OverviewDbPlacementException("Locator movement identity is not present.");
                }
            }

            var live = await GetLocatorShardAsync(current.ShardId, cancellationToken).ConfigureAwait(false);
            await using var fence = await AcquireShardControlFenceAsync(current.ShardId, live.Generation, cancellationToken)
                .ConfigureAwait(false);
            lock (_state.Gate)
            {
                var shard = RequireShard(current.ShardId);
                var target = phase switch
                {
                    OverviewDbLocatorMovementPhase.Copying or OverviewDbLocatorMovementPhase.Preparing =>
                        OverviewDbLocatorShardState.Copying,
                    OverviewDbLocatorMovementPhase.Quiescing => OverviewDbLocatorShardState.Quiescing,
                    OverviewDbLocatorMovementPhase.Drained
                        or OverviewDbLocatorMovementPhase.CaughtUp
                        or OverviewDbLocatorMovementPhase.Failed =>
                        OverviewDbLocatorShardState.Unavailable,
                    OverviewDbLocatorMovementPhase.Activated =>
                        OverviewDbLocatorShardState.Open,
                    _ => shard.State,
                };
                _state.Shards[shard.ShardId] = shard with { State = target };
                var updated = current with
                {
                    Phase = phase,
                    SourceLogSeq = sourceLogSeq,
                    DestinationLogSeq = destinationLogSeq,
                    RecordCount = recordCount,
                };
                _state.Movements[movementId] = updated;
                return updated;
            }
        }

        public async Task<OverviewDbLocatorShardRecord> SwitchLocatorMovementAsync(
            ulong movementId,
            CancellationToken cancellationToken = default)
        {
            OverviewDbLocatorMovementRecord movement;
            lock (_state.Gate)
            {
                if (!_state.Movements.TryGetValue(movementId, out movement!))
                {
                    throw new OverviewDbPlacementException("Locator movement identity is not present.");
                }
            }

            if (movement.SourceServerId != LocalServerId)
            {
                throw new OverviewDbPlacementException("Local server is not the recorded locator shard owner.");
            }

            await using var fence = await AcquireShardControlFenceAsync(
                    movement.ShardId,
                    movement.SourceGeneration,
                    cancellationToken)
                .ConfigureAwait(false);
            var live = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
            var buckets = await fence.ListLocatorBucketsAsync(cancellationToken).ConfigureAwait(false);
            if (buckets.Length != OverviewDbPlacementLimits.LocatorBucketCount)
            {
                throw new OverviewDbPlacementException("Locator bucket map is incomplete. Movement fails closed.");
            }

            lock (_state.Gate)
            {
                var current = _state.Movements[movementId];
                if (current.Phase is OverviewDbLocatorMovementPhase.Switched
                    or OverviewDbLocatorMovementPhase.Activated
                    or OverviewDbLocatorMovementPhase.Completed)
                {
                    return RequireShard(movement.ShardId);
                }

                if (current.Phase != OverviewDbLocatorMovementPhase.CaughtUp
                    || live.ServerId != LocalServerId
                    || live.Generation != movement.SourceGeneration
                    || live.DestinationServerId != movement.DestinationServerId
                    || live.State != OverviewDbLocatorShardState.Unavailable)
                {
                    throw new OverviewDbPlacementException("Locator ownership switch was rejected. Movement fails closed.");
                }

                var switched = live with
                {
                    ServerId = movement.DestinationServerId,
                    Generation = live.Generation + 1,
                    State = OverviewDbLocatorShardState.Unavailable,
                    DestinationServerId = null,
                    MovementSourceGeneration = null,
                    StoreInitialized = false,
                };
                _state.Shards[movement.ShardId] = switched;
                _state.Movements[movementId] = current with { Phase = OverviewDbLocatorMovementPhase.Switched };
                return switched;
            }
        }

        public async Task<OverviewDbLocatorMovementRecord> CancelLocatorMovementAsync(
            ulong movementId,
            CancellationToken cancellationToken = default)
        {
            OverviewDbLocatorMovementRecord movement;
            lock (_state.Gate)
            {
                if (!_state.Movements.TryGetValue(movementId, out movement!))
                {
                    throw new OverviewDbPlacementException("Locator movement identity is not present.");
                }
            }

            if (movement.Phase is OverviewDbLocatorMovementPhase.Switched
                or OverviewDbLocatorMovementPhase.Activated
                or OverviewDbLocatorMovementPhase.Completed)
            {
                throw new OverviewDbPlacementException("Locator movement ownership has already switched. Cancellation is refused.");
            }

            var live = await GetLocatorShardAsync(movement.ShardId, cancellationToken).ConfigureAwait(false);
            await using var fence = await AcquireShardControlFenceAsync(movement.ShardId, live.Generation, cancellationToken)
                .ConfigureAwait(false);
            live = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
            if (live.ServerId != movement.SourceServerId || live.Generation != movement.SourceGeneration)
            {
                throw new OverviewDbPlacementException("Locator movement ownership has already switched. Cancellation is refused.");
            }

            lock (_state.Gate)
            {
                _state.Shards[movement.ShardId] = live with
                {
                    State = OverviewDbLocatorShardState.Open,
                    DestinationServerId = null,
                    MovementSourceGeneration = null,
                };
                var cancelled = movement with { Phase = OverviewDbLocatorMovementPhase.Cancelled };
                _state.Movements[movementId] = cancelled;
                return cancelled;
            }
        }

        public async Task<OverviewDbLocatorMovementRecord> CompleteLocatorMovementAsync(
            ulong movementId,
            CancellationToken cancellationToken = default)
        {
            OverviewDbLocatorMovementRecord movement;
            lock (_state.Gate)
            {
                if (!_state.Movements.TryGetValue(movementId, out movement!))
                {
                    throw new OverviewDbPlacementException("Locator movement identity is not present.");
                }
            }

            var live = await GetLocatorShardAsync(movement.ShardId, cancellationToken).ConfigureAwait(false);
            if (live.ServerId != LocalServerId || live.ServerId != movement.DestinationServerId)
            {
                throw new OverviewDbPlacementException("Local server is not the recorded locator shard owner.");
            }

            await using var fence = await AcquireShardControlFenceAsync(movement.ShardId, live.Generation, cancellationToken)
                .ConfigureAwait(false);
            live = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
            lock (_state.Gate)
            {
                _state.Shards[movement.ShardId] = live with
                {
                    State = OverviewDbLocatorShardState.Open,
                    StoreInitialized = true,
                };
                var completed = movement with { Phase = OverviewDbLocatorMovementPhase.Completed };
                _state.Movements[movementId] = completed;
                return completed;
            }
        }

        /// <summary>Replaces one in-memory shard row. Used by fencing tests.</summary>
        public void ReplaceShard(OverviewDbLocatorShardRecord shard)
        {
            lock (_state.Gate)
            {
                _state.Shards[shard.ShardId] = shard;
            }
        }

        /// <summary>Sets the next unallocated article number before the first grant is issued.</summary>
        /// <param name="newsgroupId">Logical newsgroup.</param>
        /// <param name="nextUnallocated">Next article number to grant.</param>
        public void SetNextUnallocated(ulong newsgroupId, ulong nextUnallocated)
        {
            lock (_state.Gate)
            {
                var group = _state.Newsgroups[newsgroupId];
                _state.Newsgroups[newsgroupId] = group with { NextUnallocated = nextUnallocated };
            }
        }

        /// <summary>Replaces one bucket mapping. Used by fencing tests.</summary>
        public void ReplaceBucket(ushort bucketId, ulong shardId)
        {
            lock (_state.Gate)
            {
                _state.Buckets[bucketId] = shardId;
            }
        }

        public Task<OverviewDbPartitionRecord> BeginReplacementTailAsync(
            ulong newsgroupId,
            ulong previousPartitionId,
            int ownerServerId,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                if (_state.Successors.TryGetValue(previousPartitionId, out var existingId))
                {
                    return Task.FromResult(RequirePartition(existingId));
                }

                var previous = RequirePartition(previousPartitionId);
                var group = _state.Newsgroups[newsgroupId];
                if (previous.NewsgroupId != newsgroupId || group.TailPartitionId != previousPartitionId)
                {
                    throw new OverviewDbPlacementException("Replacement publication requires the current sealed tail.");
                }

                if (previous.State != OverviewDbPartitionState.Sealed
                    || previous.DrainState != OverviewDbDrainState.Complete)
                {
                    throw new OverviewDbPlacementException(
                        "A replacement tail cannot be published until the previous tail is sealed and drain is complete.");
                }

                if (ownerServerId != LocalServerId || !_state.Servers.ContainsKey(ownerServerId))
                {
                    throw new OverviewDbPlacementException("OverviewDB server is not present in the placement catalogue.");
                }

                if (group.AllocationExhausted || group.NextUnallocated == 0)
                {
                    throw new OverviewDbPlacementException("Article-number allocation is exhausted.");
                }

                var replacementId = _state.NextPartitionId++;
                var creating = new OverviewDbPartitionRecord(
                    replacementId,
                    newsgroupId,
                    ownerServerId,
                    1,
                    OverviewDbPartitionState.Creating,
                    null,
                    null,
                    null,
                    null,
                    null,
                    1,
                    OverviewDbDrainState.None);
                _state.Partitions[replacementId] = creating;
                _state.Successors[previousPartitionId] = replacementId;
                return Task.FromResult(creating);
            }
        }

        public Task<OverviewDbPartitionRecord> CompleteReplacementTailAsync(
            ulong previousPartitionId,
            CancellationToken cancellationToken = default)
        {
            ThrowIfUnavailable();
            lock (_state.Gate)
            {
                if (!_state.Successors.TryGetValue(previousPartitionId, out var replacementId))
                {
                    throw new OverviewDbPlacementException("Replacement tail identity is not recorded.");
                }

                var previous = RequirePartition(previousPartitionId);
                var replacement = RequirePartition(replacementId);
                var group = _state.Newsgroups[previous.NewsgroupId];
                if (replacement.State == OverviewDbPartitionState.Open && group.TailPartitionId == replacementId)
                {
                    return Task.FromResult(replacement);
                }

                OverviewDbUnsigned64.ComputeGrantRange(
                    group.NextUnallocated,
                    group.GrantSize,
                    group.AllocationExhausted,
                    out var grantLow,
                    out var grantHigh,
                    out var nextAfter,
                    out var exhausted);
                var grant = new OverviewDbGrantRecord(
                    _state.NextGrantId++,
                    group.NewsgroupId,
                    replacementId,
                    replacement.Generation,
                    grantLow,
                    grantHigh);
                _state.Grants[grant.GrantId] = grant;
                _state.Newsgroups[group.NewsgroupId] = group with
                {
                    TailPartitionId = replacementId,
                    NextUnallocated = nextAfter,
                    AllocationExhausted = exhausted,
                };
                var opened = replacement with
                {
                    State = OverviewDbPartitionState.Open,
                    RangeLow = grantLow,
                    GrantId = grant.GrantId,
                    GrantLow = grantLow,
                    GrantHigh = grantHigh,
                    NextArticleNumber = grantLow,
                    DrainState = OverviewDbDrainState.None,
                };
                _state.Partitions[replacementId] = opened;
                return Task.FromResult(opened);
            }
        }

        private void EnsurePartitionUnlocked(ulong partitionId, ulong newsgroupId)
        {
            if (_state.Partitions.ContainsKey(partitionId))
            {
                return;
            }

            _state.Partitions[partitionId] = new OverviewDbPartitionRecord(
                partitionId,
                newsgroupId,
                LocalServerId,
                1,
                OverviewDbPartitionState.Open,
                1,
                null,
                null,
                null,
                null,
                1,
                OverviewDbDrainState.None);
        }

        private async Task<IOverviewDbShardFence> AcquireShardFenceCoreAsync(
            ulong shardId,
            ulong expectedGeneration,
            bool requireWritable,
            CancellationToken cancellationToken)
        {
            ThrowIfUnavailable();
            var fence = GetShardFence(shardId);
            await fence.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                ThrowIfUnavailable();
                lock (_state.Gate)
                {
                    var shard = RequireShard(shardId);
                    if (shard.ServerId != LocalServerId)
                    {
                        throw new OverviewDbPlacementException("Local server is not the recorded locator shard owner.");
                    }

                    if (shard.Generation != expectedGeneration)
                    {
                        throw new OverviewDbPlacementException("Locator shard generation does not match the live catalogue.");
                    }

                    if (requireWritable && !OverviewDbLocatorShardStateNames.IsWritable(shard.State))
                    {
                        throw new OverviewDbPlacementException("Locator shard is not writable. Writes fail closed.");
                    }

                    return new MemoryShardFence(this, fence, shard);
                }
            }
            catch
            {
                fence.Release();
                throw;
            }
        }

        private void SeedLocatorMap(int ownerServerId)
        {
            lock (_state.Gate)
            {
                if (_state.Shards.Count > 0)
                {
                    return;
                }

                for (ulong shardId = 1; shardId <= (ulong)OverviewDbPlacementLimits.InitialLocatorShardCount; shardId++)
                {
                    _state.Shards[shardId] = new OverviewDbLocatorShardRecord(
                        shardId,
                        ownerServerId,
                        1,
                        OverviewDbLocatorShardState.Open,
                        null,
                        null,
                        false);
                }

                for (var bucket = 0; bucket < OverviewDbPlacementLimits.LocatorBucketCount; bucket++)
                {
                    _state.Buckets[(ushort)bucket] = (ulong)(bucket / 256) + 1UL;
                }
            }
        }

        private OverviewDbLocatorShardRecord RequireShard(ulong shardId)
        {
            if (!_state.Shards.TryGetValue(shardId, out var shard))
            {
                throw new OverviewDbPlacementException("Locator shard is not present in the placement catalogue.");
            }

            return shard;
        }

        private SemaphoreSlim GetShardFence(ulong shardId)
        {
            lock (_state.Gate)
            {
                if (!_state.ShardFences.TryGetValue(shardId, out var fence))
                {
                    fence = new SemaphoreSlim(1, 1);
                    _state.ShardFences[shardId] = fence;
                }

                return fence;
            }
        }

        private OverviewDbPartitionRecord RequirePartition(ulong partitionId)
        {
            if (!_state.Partitions.TryGetValue(partitionId, out var partition))
            {
                throw new OverviewDbPlacementException("Partition is not present in the placement catalogue.");
            }

            return partition;
        }

        private SemaphoreSlim GetFence(ulong partitionId)
        {
            lock (_state.Gate)
            {
                if (!_state.Fences.TryGetValue(partitionId, out var fence))
                {
                    fence = new SemaphoreSlim(1, 1);
                    _state.Fences[partitionId] = fence;
                }

                return fence;
            }
        }

        private void ThrowIfUnavailable()
        {
            if (Unavailable)
            {
                throw new OverviewDbPlacementException("MySQL primary is unavailable. Writes fail closed.");
            }
        }

        private sealed class State
        {
            public object Gate { get; } = new();

            public Dictionary<ulong, OverviewDbPartitionRecord> Partitions { get; } = [];

            public Dictionary<ulong, OverviewDbNewsgroupRecord> Newsgroups { get; } = [];

            public Dictionary<string, ulong> Names { get; } = new(StringComparer.Ordinal);

            public Dictionary<int, string> Servers { get; } = [];

            public Dictionary<int, string> LocatorEndpoints { get; } = [];

            public Dictionary<ulong, OverviewDbLocatorShardRecord> Shards { get; } = [];

            public Dictionary<ulong, OverviewDbLocatorMovementRecord> Movements { get; } = [];

            public ulong NextMovementId = 1;

            public Dictionary<ushort, ulong> Buckets { get; } = [];

            public Dictionary<ulong, SemaphoreSlim> Fences { get; } = [];

            public Dictionary<ulong, SemaphoreSlim> ShardFences { get; } = [];

            public Dictionary<ulong, OverviewDbGrantRecord> Grants { get; } = [];

            public Dictionary<(ulong PartitionId, ulong ProducerId), ulong> Streams { get; } = [];

            public Dictionary<ulong, ulong> Successors { get; } = [];

            public ulong NextGrantId = 1;

            public ulong NextPartitionId = 1_000;

            public int Unavailable;

            public int SchemaVersion = OverviewDbPlacementLimits.SchemaVersion;
        }

        private sealed class MemoryFence : IOverviewDbAppendFence
        {
            private readonly InMemoryOverviewDbPlacementCatalogue _catalogue;
            private readonly SemaphoreSlim _fence;
            private int _disposed;

            public MemoryFence(
                InMemoryOverviewDbPlacementCatalogue catalogue,
                SemaphoreSlim fence,
                OverviewDbPartitionRecord partition)
            {
                _catalogue = catalogue;
                _fence = fence;
                PartitionId = partition.PartitionId;
                Generation = partition.Generation;
                ServerId = partition.ServerId;
            }

            public ulong PartitionId { get; }

            public ulong Generation { get; }

            public int ServerId { get; }

            public Task ConfirmHeldAsync(CancellationToken cancellationToken = default)
            {
                if (Volatile.Read(ref _disposed) == 1)
                {
                    throw new OverviewDbPlacementException("Append fence is no longer held. Writes fail closed.");
                }

                _catalogue.ThrowIfUnavailable();
                return Task.CompletedTask;
            }

            public ValueTask DisposeAsync()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 0)
                {
                    _fence.Release();
                }

                return ValueTask.CompletedTask;
            }
        }

        private sealed class MemoryShardFence : IOverviewDbShardFence
        {
            private readonly InMemoryOverviewDbPlacementCatalogue _catalogue;
            private readonly SemaphoreSlim _fence;
            private int _disposed;

            public MemoryShardFence(
                InMemoryOverviewDbPlacementCatalogue catalogue,
                SemaphoreSlim fence,
                OverviewDbLocatorShardRecord shard)
            {
                _catalogue = catalogue;
                _fence = fence;
                ShardId = shard.ShardId;
                Generation = shard.Generation;
                ServerId = shard.ServerId;
            }

            public ulong ShardId { get; }

            public ulong Generation { get; }

            public int ServerId { get; }

            public Task ConfirmHeldAsync(CancellationToken cancellationToken = default)
            {
                if (Volatile.Read(ref _disposed) == 1)
                {
                    throw new OverviewDbPlacementException("Locator shard fence is no longer held. Writes fail closed.");
                }

                _catalogue.ThrowIfUnavailable();
                _catalogue.ShardConfirmHeldCount++;
                if (_catalogue.FailNextShardConfirmHeld
                    || (_catalogue.FailShardConfirmHeldOnCount > 0
                        && _catalogue.ShardConfirmHeldCount == _catalogue.FailShardConfirmHeldOnCount))
                {
                    _catalogue.FailNextShardConfirmHeld = false;
                    throw new OverviewDbPlacementException("Locator shard fence is no longer held. Writes fail closed.");
                }

                return Task.CompletedTask;
            }

            public Task<OverviewDbLocatorShardRecord> ReadLiveShardAsync(CancellationToken cancellationToken = default)
            {
                ConfirmHeldAsync(cancellationToken).GetAwaiter().GetResult();
                return _catalogue.GetLocatorShardAsync(ShardId, cancellationToken);
            }

            public Task<ulong> ReadLiveBucketShardAsync(ushort bucketId, CancellationToken cancellationToken = default)
            {
                ConfirmHeldAsync(cancellationToken).GetAwaiter().GetResult();
                return _catalogue.GetLocatorBucketShardAsync(bucketId, cancellationToken);
            }

            public Task<OverviewDbPartitionRecord[]> ListPartitionsAsync(CancellationToken cancellationToken = default)
            {
                ConfirmHeldAsync(cancellationToken).GetAwaiter().GetResult();
                return _catalogue.ListPartitionsAsync(cancellationToken);
            }

            public Task<OverviewDbPartitionRecord> GetPartitionAsync(
                ulong partitionId,
                CancellationToken cancellationToken = default)
            {
                ConfirmHeldAsync(cancellationToken).GetAwaiter().GetResult();
                return _catalogue.GetPartitionAsync(partitionId, cancellationToken);
            }

            public Task<OverviewDbLocatorBucketRecord[]> ListLocatorBucketsAsync(
                CancellationToken cancellationToken = default)
            {
                ConfirmHeldAsync(cancellationToken).GetAwaiter().GetResult();
                _catalogue.ThrowIfUnavailable();
                lock (_catalogue._state.Gate)
                {
                    var rows = _catalogue._state.Buckets
                        .OrderBy(static pair => pair.Key)
                        .Select(static pair => new OverviewDbLocatorBucketRecord(pair.Key, pair.Value))
                        .ToArray();
                    return Task.FromResult(rows);
                }
            }

            public Task<OverviewDbLocatorShardRecord> TransitionLocatorShardStateAsync(
                OverviewDbLocatorShardState newState,
                CancellationToken cancellationToken = default)
            {
                ConfirmHeldAsync(cancellationToken).GetAwaiter().GetResult();
                lock (_catalogue._state.Gate)
                {
                    var shard = _catalogue.RequireShard(ShardId);
                    if (shard.ServerId != ServerId || shard.Generation != Generation)
                    {
                        throw new OverviewDbPlacementException(
                            "Locator shard ownership or generation changed during rebuild. Rebuild fails closed.");
                    }

                    if (shard.State == newState)
                    {
                        return Task.FromResult(shard);
                    }

                    if (!OverviewDbLocatorRebuildTransitions.IsAllowed(shard.State, newState))
                    {
                        throw new OverviewDbPlacementException(
                            "Locator shard rebuild state transition was rejected by the live catalogue.");
                    }

                    var updated = shard with { State = newState };
                    _catalogue._state.Shards[ShardId] = updated;
                    return Task.FromResult(updated);
                }
            }

            public Task<OverviewDbLocatorShardRecord> MarkStoreInitializedAsync(
                CancellationToken cancellationToken = default)
            {
                ConfirmHeldAsync(cancellationToken).GetAwaiter().GetResult();
                lock (_catalogue._state.Gate)
                {
                    var shard = _catalogue.RequireShard(ShardId);
                    if (shard.ServerId != ServerId || shard.Generation != Generation)
                    {
                        throw new OverviewDbPlacementException("Locator shard store initialisation was rejected.");
                    }

                    var updated = shard with { StoreInitialized = true };
                    _catalogue._state.Shards[ShardId] = updated;
                    return Task.FromResult(updated);
                }
            }

            public ValueTask DisposeAsync()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 0)
                {
                    _fence.Release();
                }

                return ValueTask.CompletedTask;
            }
        }
    }
}

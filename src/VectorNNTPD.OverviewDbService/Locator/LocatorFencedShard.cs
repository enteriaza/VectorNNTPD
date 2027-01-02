using System.Diagnostics;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Membership;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Fenced local facade over one unchanged Stage 2 <see cref="LocatorShardStore"/>.
    /// </summary>
    /// <remarks>
    /// Success is returned only after the Stage 2 durable append and a final confirmation that the
    /// same MySQL named-lock connection still holds <c>overviewdb:l:{shardId}</c> and that live
    /// owner, generation, writable state, and bucket mapping are unchanged. Fence loss blocks later
    /// writes. Durable frames are never rolled back after an ambiguous confirmation failure.
    /// </remarks>
    public sealed class LocatorFencedShard : IAsyncDisposable
    {
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly LocatorShardStore _store;
        private readonly ILogger? _logger;
        private readonly ulong _generation;
        private readonly TaskCompletionSource _drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private TaskCompletionSource? _idleWaiters;
        private readonly List<PendingFencedUpsert> _pendingWrites = [];
        private readonly object _writeGate = new();
        private int _writesBlocked;
        private int _disposed;
        private int _active;
        private int _writeFlushScheduled;

        /// <summary>Creates a facade over an opened Stage 2 store.</summary>
        /// <param name="catalogue">Live placement authority.</param>
        /// <param name="store">Opened local shard store.</param>
        /// <param name="generation">Generation observed when the shard was opened.</param>
        /// <param name="logger">Optional logger.</param>
        public LocatorFencedShard(
            IOverviewDbPlacementCatalogue catalogue,
            LocatorShardStore store,
            ulong generation,
            ILogger? logger = null)
        {
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(store);
            _catalogue = catalogue;
            _store = store;
            _generation = generation;
            _logger = logger;
        }

        /// <summary>Physical shard identity.</summary>
        public ulong ShardId => _store.ShardId;

        /// <summary>Generation observed at open.</summary>
        public ulong Generation => _generation;

        /// <summary>True when a lost fence, quiesce, or disposed facade has blocked writes.</summary>
        public bool WritesBlocked => Volatile.Read(ref _writesBlocked) == 1;

        /// <summary>Last committed locator log sequence recovered or written by the local store.</summary>
        internal ulong LastCommittedLogSeq => _store.LastCommittedLogSeq;

        /// <summary>Returns independent copies of every derived membership reference.</summary>
        /// <returns>Membership references currently present in the recovered index.</returns>
        internal LocatorMembershipReference[] SnapshotMemberships() => _store.SnapshotMemberships();

        /// <summary>
        /// Stops admitting new writes and waits for in-flight operations to finish.
        /// </summary>
        /// <returns>A task that completes when no locator operation remains in progress.</returns>
        public async Task QuiesceWritesAsync()
        {
            Volatile.Write(ref _writesBlocked, 1);
            if (Volatile.Read(ref _active) == 0)
            {
                return;
            }

            var waiter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var current = Interlocked.CompareExchange(ref _idleWaiters, waiter, null) ?? waiter;
            if (Volatile.Read(ref _active) == 0)
            {
                current.TrySetResult();
            }

            await current.Task.ConfigureAwait(false);
        }

        /// <summary>Allows writes again after a cancelled movement restored source <c>Open</c>.</summary>
        internal void ResumeWrites()
        {
            if (Volatile.Read(ref _disposed) == 0)
            {
                Volatile.Write(ref _writesBlocked, 0);
            }
        }

        /// <summary>
        /// Inserts or confirms one membership reference under the locator-shard fence.
        /// </summary>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <param name="newsgroup">Canonical newsgroup octets.</param>
        /// <param name="partitionId">Stable partition identity.</param>
        /// <param name="articleNumber">Unsigned 64-bit article number.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Durable inserted or already present after fence confirmation.</returns>
        public async Task<LocatorUpsertStatus> UpsertAsync(
            ReadOnlyMemory<byte> messageId,
            ReadOnlyMemory<byte> newsgroup,
            ulong partitionId,
            ulong articleNumber,
            CancellationToken cancellationToken = default)
        {
            BeginOperation(write: true);
            try
            {
                var error = LocatorRecordCodec.Validate(messageId.Span, newsgroup.Span, partitionId, articleNumber);
                if (error != VectorNNTPD.OverviewDbService.Contracts.ContractError.None)
                {
                    throw new LocatorShardException($"Locator upsert rejected: {error}.");
                }

                cancellationToken.ThrowIfCancellationRequested();
                var pending = new PendingFencedUpsert(
                    messageId.ToArray(),
                    newsgroup.ToArray(),
                    partitionId,
                    articleNumber,
                    LocatorHash.BucketId(messageId.Span));
                var startFlush = false;
                lock (_writeGate)
                {
                    ThrowIfWritesUnavailable();
                    _pendingWrites.Add(pending);
                    if (_writeFlushScheduled == 0)
                    {
                        _writeFlushScheduled = 1;
                        startFlush = true;
                    }
                }

                if (startFlush)
                {
                    await Task.Run(FlushPendingWritesAsync).ConfigureAwait(false);
                }

                return await pending.Completion.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                EndOperation();
            }
        }

        /// <summary>
        /// Inserts or confirms several membership references under one locator-shard fence.
        /// </summary>
        /// <param name="messageIds">Exact Message-ID octets.</param>
        /// <param name="newsgroups">Canonical newsgroup octets.</param>
        /// <param name="partitionIds">Stable partition identities.</param>
        /// <param name="articleNumbers">Unsigned 64-bit article numbers.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Durable inserted or already present after one shared fence confirmation.</returns>
        public async Task<LocatorUpsertStatus[]> UpsertBatchAsync(
            ReadOnlyMemory<byte>[] messageIds,
            ReadOnlyMemory<byte>[] newsgroups,
            ulong[] partitionIds,
            ulong[] articleNumbers,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(messageIds);
            ArgumentNullException.ThrowIfNull(newsgroups);
            ArgumentNullException.ThrowIfNull(partitionIds);
            ArgumentNullException.ThrowIfNull(articleNumbers);
            if (messageIds.Length != newsgroups.Length
                || messageIds.Length != partitionIds.Length
                || messageIds.Length != articleNumbers.Length)
            {
                throw new ArgumentException("Locator upsert batch lengths must match.");
            }

            if (messageIds.Length == 0)
            {
                return [];
            }

            BeginOperation(write: true);
            try
            {
                var pending = new PendingFencedUpsert[messageIds.Length];
                var startFlush = false;
                lock (_writeGate)
                {
                    ThrowIfWritesUnavailable();
                    for (var i = 0; i < messageIds.Length; i++)
                    {
                        var error = LocatorRecordCodec.Validate(
                            messageIds[i].Span,
                            newsgroups[i].Span,
                            partitionIds[i],
                            articleNumbers[i]);
                        if (error != VectorNNTPD.OverviewDbService.Contracts.ContractError.None)
                        {
                            throw new LocatorShardException($"Locator upsert rejected: {error}.");
                        }

                        pending[i] = new PendingFencedUpsert(
                            messageIds[i].ToArray(),
                            newsgroups[i].ToArray(),
                            partitionIds[i],
                            articleNumbers[i],
                            LocatorHash.BucketId(messageIds[i].Span));
                        _pendingWrites.Add(pending[i]);
                    }

                    if (_writeFlushScheduled == 0)
                    {
                        _writeFlushScheduled = 1;
                        startFlush = true;
                    }
                }

                if (startFlush)
                {
                    await Task.Run(FlushPendingWritesAsync).ConfigureAwait(false);
                }

                var statuses = new LocatorUpsertStatus[pending.Length];
                for (var i = 0; i < pending.Length; i++)
                {
                    statuses[i] = await pending[i].Completion.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                }

                return statuses;
            }
            finally
            {
                EndOperation();
            }
        }

        /// <summary>
        /// Commits queued writes under one shard fence. Each record is acknowledged only after the
        /// shared durable store commit, a final live authority confirmation, and fence release.
        /// </summary>
        private async Task FlushPendingWritesAsync()
        {
            while (true)
            {
                PendingFencedUpsert[] batch;
                lock (_writeGate)
                {
                    if (_pendingWrites.Count == 0)
                    {
                        _writeFlushScheduled = 0;
                        return;
                    }

                    batch = [.. _pendingWrites];
                    _pendingWrites.Clear();
                }

                IOverviewDbShardFence? fence = null;
                LocatorUpsertStatus[]? statuses = null;
                Exception? failure = null;
                try
                {
                    var acquireStarted = Stopwatch.GetTimestamp();
                    fence = await _catalogue.AcquireShardFenceAsync(ShardId, _generation, CancellationToken.None)
                        .ConfigureAwait(false);
                    OverviewMembershipBatchTimings.AddLocatorWriteAcquire(acquireStarted);
                    var validateStarted = Stopwatch.GetTimestamp();
                    await ValidateBatchAuthorityAsync(fence, batch, CancellationToken.None).ConfigureAwait(false);
                    OverviewMembershipBatchTimings.AddLocatorWriteValidate(validateStarted);

                    var storeStarted = Stopwatch.GetTimestamp();
                    var upserts = new Task<LocatorUpsertStatus>[batch.Length];
                    for (var i = 0; i < batch.Length; i++)
                    {
                        upserts[i] = _store.UpsertAsync(
                                batch[i].MessageId,
                                batch[i].Newsgroup,
                                batch[i].PartitionId,
                                batch[i].ArticleNumber)
                            .AsTask();
                    }

                    statuses = await Task.WhenAll(upserts).ConfigureAwait(false);
                    OverviewMembershipBatchTimings.AddLocatorWriteStore(storeStarted);

                    var confirmStarted = Stopwatch.GetTimestamp();
                    await fence.ConfirmHeldAsync(CancellationToken.None).ConfigureAwait(false);
                    await ValidateBatchAuthorityAsync(fence, batch, CancellationToken.None).ConfigureAwait(false);
                    OverviewMembershipBatchTimings.AddLocatorWriteConfirm(confirmStarted);
                }
                catch (Exception ex) when (ex is OverviewDbPlacementException or LocatorShardException)
                {
                    BlockWritesIfFenceLost(ex);
                    if (_logger is not null)
                    {
                        LocatorLogMessages.OperationRejected(_logger, ShardId, Classify(ex));
                    }

                    failure = ex;
                }
                catch (Exception ex)
                {
                    failure = ex;
                }
                finally
                {
                    if (fence is not null)
                    {
                        await fence.DisposeAsync().ConfigureAwait(false);
                    }
                }

                if (failure is not null)
                {
                    for (var i = 0; i < batch.Length; i++)
                    {
                        batch[i].Completion.TrySetException(failure);
                    }

                    continue;
                }

                for (var i = 0; i < batch.Length; i++)
                {
                    if (_logger is not null)
                    {
                        LocatorLogMessages.AppendCompleted(_logger, ShardId, statuses![i].ToString());
                    }

                    batch[i].Completion.TrySetResult(statuses![i]);
                }
            }
        }

        /// <summary>
        /// Looks up every membership reference for the exact Message-ID octets.
        /// </summary>
        /// <param name="messageId">Exact Message-ID octets.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Independent membership references, or an empty list when the available shard has none.</returns>
        /// <remarks>
        /// Catalogue unreadability, a non-serving state, or a closed store fails closed. An empty list
        /// is returned only after those checks succeed.
        /// </remarks>
        public async Task<IReadOnlyList<LocatorMembershipReference>> LookupAsync(
            ReadOnlyMemory<byte> messageId,
            CancellationToken cancellationToken = default)
        {
            BeginOperation(write: false);
            try
            {
                var live = await _catalogue.GetLocatorShardAsync(ShardId, cancellationToken).ConfigureAwait(false);
                if (live.ServerId != _catalogue.LocalServerId
                    || live.Generation != _generation
                    || !OverviewDbLocatorShardStateNames.IsLookupServing(live.State))
                {
                    throw new OverviewDbPlacementException("Locator shard lookup is unavailable. Absence is not confirmed.");
                }

                var bucketId = LocatorHash.BucketId(messageId.Span);
                var mapped = await _catalogue.GetLocatorBucketShardAsync(bucketId, cancellationToken).ConfigureAwait(false);
                if (mapped != ShardId)
                {
                    throw new OverviewDbPlacementException("Locator bucket mapping does not match this shard. Lookup fails closed.");
                }

                return _store.Lookup(messageId.Span);
            }
            finally
            {
                EndOperation();
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            Volatile.Write(ref _writesBlocked, 1);
            if (Volatile.Read(ref _active) == 0)
            {
                _drained.TrySetResult();
            }

            await _drained.Task.ConfigureAwait(false);
            await _store.DisposeAsync().ConfigureAwait(false);
        }

        private void BeginOperation(bool write)
        {
            if (write)
            {
                ThrowIfWritesUnavailable();
            }
            else
            {
                ThrowIfDisposed();
            }

            Interlocked.Increment(ref _active);
            if (Volatile.Read(ref _disposed) == 1)
            {
                EndOperation();
                ThrowIfDisposed();
            }
        }

        private void EndOperation()
        {
            if (Interlocked.Decrement(ref _active) != 0)
            {
                return;
            }

            if (Volatile.Read(ref _disposed) == 1)
            {
                _drained.TrySetResult();
            }

            Interlocked.Exchange(ref _idleWaiters, null)?.TrySetResult();
        }

        /// <summary>
        /// Confirms live shard authority once and each distinct bucket mapping in the write batch.
        /// </summary>
        /// <remarks>
        /// Every record still fails closed if its bucket no longer maps to this shard. Repeated
        /// identical bucket checks are coalesced; a cached last-known owner is not used.
        /// </remarks>
        private async Task ValidateBatchAuthorityAsync(
            IOverviewDbShardFence fence,
            PendingFencedUpsert[] batch,
            CancellationToken cancellationToken)
        {
            var buckets = new List<ushort>();
            var seen = new HashSet<ushort>();
            for (var i = 0; i < batch.Length; i++)
            {
                if (seen.Add(batch[i].BucketId))
                {
                    buckets.Add(batch[i].BucketId);
                }
            }

            var live = await fence.ReadLiveWriteAuthorityAsync(buckets, cancellationToken).ConfigureAwait(false);
            if (live.Shard.ServerId != _catalogue.LocalServerId || live.Shard.Generation != _generation)
            {
                throw new OverviewDbPlacementException("Locator shard owner or generation changed. Writes fail closed.");
            }

            if (!OverviewDbLocatorShardStateNames.IsWritable(live.Shard.State))
            {
                throw new OverviewDbPlacementException("Locator shard is not writable. Writes fail closed.");
            }

            for (var i = 0; i < buckets.Count; i++)
            {
                if (!live.Buckets.TryGetValue(buckets[i], out var shardId) || shardId != ShardId)
                {
                    throw new OverviewDbPlacementException("Locator bucket mapping does not match this shard. Writes fail closed.");
                }
            }
        }

        private void ThrowIfWritesUnavailable()
        {
            ThrowIfDisposed();
            if (Volatile.Read(ref _writesBlocked) == 1)
            {
                throw new OverviewDbPlacementException("Locator shard is unavailable for writes. Writes fail closed.");
            }
        }

        private void ThrowIfDisposed()
        {
            if (Volatile.Read(ref _disposed) == 1)
            {
                throw new OverviewDbPlacementException("Locator shard is unavailable. Absence is not confirmed.");
            }
        }

        private void BlockWritesIfFenceLost(Exception exception)
        {
            if (exception is OverviewDbPlacementException
                && (exception.Message.Contains("fence", StringComparison.OrdinalIgnoreCase)
                    || exception.Message.Contains("connection was lost", StringComparison.OrdinalIgnoreCase)))
            {
                Volatile.Write(ref _writesBlocked, 1);
                if (_logger is not null)
                {
                    LocatorLogMessages.FenceLost(_logger, ShardId, _generation);
                }
            }
        }

        private static string Classify(Exception exception) =>
            exception switch
            {
                LocatorShardException => "StorageFailure",
                OverviewDbPlacementException placement when placement.Message.Contains("generation", StringComparison.OrdinalIgnoreCase)
                    => "GenerationMismatch",
                OverviewDbPlacementException placement when placement.Message.Contains("owner", StringComparison.OrdinalIgnoreCase)
                    => "OwnershipMismatch",
                OverviewDbPlacementException placement when placement.Message.Contains("bucket", StringComparison.OrdinalIgnoreCase)
                    => "BucketMismatch",
                OverviewDbPlacementException placement when placement.Message.Contains("writable", StringComparison.OrdinalIgnoreCase)
                    => "ShardNotWritable",
                OverviewDbPlacementException placement when placement.Message.Contains("fence", StringComparison.OrdinalIgnoreCase)
                    => "FenceLost",
                _ => "CatalogueUnavailable",
            };

        /// <summary>One fenced locator write waiting for the shared fence and durable commit.</summary>
        private sealed class PendingFencedUpsert
        {
            public PendingFencedUpsert(
                byte[] messageId,
                byte[] newsgroup,
                ulong partitionId,
                ulong articleNumber,
                ushort bucketId)
            {
                MessageId = messageId;
                Newsgroup = newsgroup;
                PartitionId = partitionId;
                ArticleNumber = articleNumber;
                BucketId = bucketId;
                Completion = new TaskCompletionSource<LocatorUpsertStatus>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            public byte[] MessageId { get; }

            public byte[] Newsgroup { get; }

            public ulong PartitionId { get; }

            public ulong ArticleNumber { get; }

            public ushort BucketId { get; }

            public TaskCompletionSource<LocatorUpsertStatus> Completion { get; }
        }
    }
}

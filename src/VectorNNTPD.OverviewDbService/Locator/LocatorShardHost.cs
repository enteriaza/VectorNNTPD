using VectorNNTPD.Common.Configuration;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>
    /// Opens, recovers, and disposes every locator shard locally owned by this process.
    /// </summary>
    public sealed class LocatorShardHost : IAsyncDisposable
    {
        private readonly IOverviewDbPlacementCatalogue _catalogue;
        private readonly ILogger<LocatorShardHost> _logger;
        private readonly Dictionary<ulong, LocatorFencedShard> _shards = [];
        private readonly object _gate = new();
        private string _dataDirectory = string.Empty;
        private long _maxSegmentBytes;
        private int _accepting = 1;
        private int _disposed;

        /// <summary>Creates the host over the live catalogue.</summary>
        /// <param name="catalogue">Live placement authority.</param>
        /// <param name="logger">Lifecycle logger.</param>
        public LocatorShardHost(IOverviewDbPlacementCatalogue catalogue, ILogger<LocatorShardHost> logger)
        {
            ArgumentNullException.ThrowIfNull(catalogue);
            ArgumentNullException.ThrowIfNull(logger);
            _catalogue = catalogue;
            _logger = logger;
        }

        /// <summary>Number of locally opened shards.</summary>
        public int OpenedCount
        {
            get
            {
                lock (_gate)
                {
                    return _shards.Count;
                }
            }
        }

        /// <summary>Gets an opened fenced shard.</summary>
        /// <param name="shardId">Shard identity.</param>
        /// <returns>The opened facade.</returns>
        public LocatorFencedShard GetShard(ulong shardId)
        {
            if (!TryGetShard(shardId, out var shard))
            {
                throw new OverviewDbPlacementException("Locator shard is not open on this process.");
            }

            return shard;
        }

        /// <summary>Tries to get an opened fenced shard without treating absence as a missing Message-ID.</summary>
        /// <param name="shardId">Shard identity.</param>
        /// <param name="shard">Opened facade when present.</param>
        /// <returns><see langword="true"/> when the shard is open on this process.</returns>
        public bool TryGetShard(ulong shardId, out LocatorFencedShard shard)
        {
            shard = null!;
            if (Volatile.Read(ref _accepting) == 0)
            {
                return false;
            }

            lock (_gate)
            {
                return _shards.TryGetValue(shardId, out shard!);
            }
        }

        /// <summary>Opens every locally owned shard after live catalogue reads.</summary>
        /// <param name="dataDirectory">Configured OverviewDB data directory.</param>
        /// <param name="maxSegmentBytes">Stage 2 maximum segment size.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when owned shards have been opened or marked Unavailable.</returns>
        public async Task StartAsync(
            string dataDirectory,
            long maxSegmentBytes,
            CancellationToken cancellationToken = default)
        {
            var resolved = ApplicationLocalPath.ResolveApplicationLocalPath(dataDirectory, AppContext.BaseDirectory);
            _dataDirectory = resolved;
            _maxSegmentBytes = maxSegmentBytes;
            var owned = await _catalogue.ListLocallyOwnedLocatorShardsAsync(cancellationToken).ConfigureAwait(false);
            foreach (var shard in owned)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await OpenOwnedShardAsync(resolved, maxSegmentBytes, shard, cancellationToken).ConfigureAwait(false);
            }
        }

        /// <summary>Resolved data directory recorded at start.</summary>
        public string DataDirectory => _dataDirectory;

        /// <summary>Maximum locator segment size recorded at start.</summary>
        public long MaxSegmentBytes => _maxSegmentBytes;

        /// <summary>
        /// Detaches and disposes one opened shard so rebuild can replace its storage.
        /// </summary>
        /// <param name="shardId">Shard identity.</param>
        /// <returns>A task that completes when the writer lock is released.</returns>
        public async Task DetachShardAsync(ulong shardId)
        {
            LocatorFencedShard? shard = null;
            lock (_gate)
            {
                if (_shards.Remove(shardId, out var existing))
                {
                    shard = existing;
                }
            }

            if (shard is not null)
            {
                await shard.DisposeAsync().ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Opens the authoritative shard directory and attaches it for lookup and writes.
        /// </summary>
        /// <param name="shardId">Shard identity.</param>
        /// <param name="generation">Live generation observed while the rebuild fence is held.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when the shard is attached.</returns>
        public async Task AttachOpenedShardAsync(
            ulong shardId,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (string.IsNullOrWhiteSpace(_dataDirectory) || _maxSegmentBytes <= 0)
            {
                throw new OverviewDbPlacementException("Locator shard host has not started.");
            }

            var store = await LocatorShardStore.OpenAsync(new LocatorShardOptions
            {
                DataDirectory = _dataDirectory,
                ShardId = shardId,
                MaxSegmentBytes = _maxSegmentBytes,
            }).ConfigureAwait(false);
            var facade = new LocatorFencedShard(_catalogue, store, generation, _logger);
            lock (_gate)
            {
                if (_shards.ContainsKey(shardId))
                {
                    throw new OverviewDbPlacementException("Locator shard is already open on this process.");
                }

                _shards[shardId] = facade;
            }
        }

        /// <summary>Stops new operations and disposes opened stores.</summary>
        /// <returns>A task that completes when writer locks are released.</returns>
        public async Task StopAsync()
        {
            Volatile.Write(ref _accepting, 0);
            LocatorFencedShard[] shards;
            lock (_gate)
            {
                shards = [.. _shards.Values];
                _shards.Clear();
            }

            foreach (var shard in shards)
            {
                await shard.DisposeAsync().ConfigureAwait(false);
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            await StopAsync().ConfigureAwait(false);
        }

        private async Task OpenOwnedShardAsync(
            string dataDirectory,
            long maxSegmentBytes,
            OverviewDbLocatorShardRecord shard,
            CancellationToken cancellationToken)
        {
            var fence = await _catalogue.AcquireShardControlFenceAsync(
                    shard.ShardId,
                    shard.Generation,
                    cancellationToken)
                .ConfigureAwait(false);
            OverviewDbLocatorShardRecord live;
            LocatorShardStore? store = null;
            var recoveryFailed = false;
            var missingUnavailable = false;
            try
            {
                live = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
                if (live.ServerId != _catalogue.LocalServerId || live.Generation != shard.Generation)
                {
                    throw new OverviewDbPlacementException("Locator shard ownership changed during startup.");
                }

                if (live.State is OverviewDbLocatorShardState.Unavailable or OverviewDbLocatorShardState.Rebuilding)
                {
                    LocatorLogMessages.ShardUnavailable(
                        _logger,
                        live.ShardId,
                        live.Generation,
                        OverviewDbLocatorShardStateNames.ToCatalogueName(live.State));
                    return;
                }

                var directory = LocatorShardStore.ShardDirectory(dataDirectory, live.ShardId);
                var missingDirectory = !Directory.Exists(directory);
                var createEmptyShard = missingDirectory
                    && !live.StoreInitialized
                    && live.State == OverviewDbLocatorShardState.Open;
                if (missingDirectory && !createEmptyShard)
                {
                    missingUnavailable = true;
                }
                else
                {
                    try
                    {
                        store = await LocatorShardStore.OpenAsync(new LocatorShardOptions
                        {
                            DataDirectory = dataDirectory,
                            ShardId = live.ShardId,
                            MaxSegmentBytes = maxSegmentBytes,
                        }).ConfigureAwait(false);
                    }
                    catch (LocatorShardException ex) when (IsWriterLockFailure(ex))
                    {
                        throw new OverviewDbPlacementException(
                            "Locator shard writer lock could not be acquired. Host start fails closed.",
                            ex);
                    }
                    catch (Exception ex) when (ex is LocatorShardException or IOException)
                    {
                        recoveryFailed = true;
                    }
                }
            }
            finally
            {
                await fence.DisposeAsync().ConfigureAwait(false);
            }

            if (missingUnavailable)
            {
                await MarkUnavailableAsync(live, "MissingDirectory", cancellationToken).ConfigureAwait(false);
                return;
            }

            if (recoveryFailed || store is null)
            {
                await MarkUnavailableAsync(live, "StorageFailure", cancellationToken).ConfigureAwait(false);
                return;
            }

            try
            {
                if (!live.StoreInitialized)
                {
                    await _catalogue.MarkLocatorShardStoreInitializedAsync(live.ShardId, live.Generation, cancellationToken)
                        .ConfigureAwait(false);
                }
            }
            catch
            {
                await store.DisposeAsync().ConfigureAwait(false);
                throw;
            }

            var facade = new LocatorFencedShard(_catalogue, store, live.Generation, _logger);
            lock (_gate)
            {
                _shards[live.ShardId] = facade;
            }

            LocatorLogMessages.ShardOpened(
                _logger,
                live.ShardId,
                live.Generation,
                OverviewDbLocatorShardStateNames.ToCatalogueName(live.State),
                live.ServerId);
        }

        private static bool IsWriterLockFailure(LocatorShardException exception) =>
            exception.Message.Contains("writer ownership", StringComparison.OrdinalIgnoreCase);

        private async Task MarkUnavailableAsync(
            OverviewDbLocatorShardRecord shard,
            string reason,
            CancellationToken cancellationToken)
        {
            try
            {
                await _catalogue.MarkLocatorShardUnavailableAsync(shard.ShardId, shard.Generation, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OverviewDbPlacementException)
            {
            }

            LocatorLogMessages.ShardUnavailable(_logger, shard.ShardId, shard.Generation, reason);
        }
    }
}

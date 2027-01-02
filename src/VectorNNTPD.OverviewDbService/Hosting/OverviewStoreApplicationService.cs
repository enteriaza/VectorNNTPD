using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Logging;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Supervises the single local <see cref="OverviewStore"/> for the process lifetime.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Startup opens the store root, recovers every existing partition, then publishes the store.
    /// The application lifecycle does not reach Running until this method completes.
    /// </para>
    /// <para>
    /// Shutdown stops publishing the store, then disposes it. Partition disposal completes the writer
    /// loop so already accepted ingest reaches its durable completion boundary. This service does not
    /// invent a separate drain queue.
    /// </para>
    /// </remarks>
    internal sealed class OverviewStoreApplicationService : IApplicationService, IAsyncDisposable
    {
        private readonly OverviewDbOptions _options;
        private readonly OverviewStoreHolder _holder;
        private readonly IOverviewDbPlacementCatalogue _placement;
        private readonly ILogger<OverviewStoreApplicationService> _logger;
        private readonly Func<OverviewStore, ValueTask> _disposeStore;
        private OverviewStore? _store;
        private string _resolvedDirectory = string.Empty;
        private int _started;
        private int _storeDisposed;
        private int _disposed;

        /// <summary>Creates the store lifecycle service.</summary>
        /// <param name="options">Validated host options.</param>
        /// <param name="holder">Publication point for the recovered store.</param>
        /// <param name="placement">Live placement catalogue used to fence partition open and ingest.</param>
        /// <param name="logger">Store lifecycle logger.</param>
        public OverviewStoreApplicationService(
            IOptions<OverviewDbOptions> options,
            OverviewStoreHolder holder,
            IOverviewDbPlacementCatalogue placement,
            ILogger<OverviewStoreApplicationService> logger)
            : this(options, holder, placement, logger, static store => store.DisposeAsync())
        {
        }

        /// <summary>Creates the store lifecycle service with a test dispose seam.</summary>
        /// <param name="options">Validated host options.</param>
        /// <param name="holder">Publication point for the recovered store.</param>
        /// <param name="placement">Live placement catalogue used to fence partition open and ingest.</param>
        /// <param name="logger">Store lifecycle logger.</param>
        /// <param name="disposeStore">Store disposal callback. Production uses <see cref="OverviewStore.DisposeAsync"/>.</param>
        internal OverviewStoreApplicationService(
            IOptions<OverviewDbOptions> options,
            OverviewStoreHolder holder,
            IOverviewDbPlacementCatalogue placement,
            ILogger<OverviewStoreApplicationService> logger,
            Func<OverviewStore, ValueTask> disposeStore)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(holder);
            ArgumentNullException.ThrowIfNull(placement);
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentNullException.ThrowIfNull(disposeStore);
            _options = options.Value;
            _holder = holder;
            _placement = placement;
            _logger = logger;
            _disposeStore = disposeStore;
        }

        /// <inheritdoc />
        public string Name => "OverviewStore";

        /// <inheritdoc />
        public Task? Execution => null;

        /// <summary>Gets the number of times this service disposed the store.</summary>
        internal int DisposeCount { get; private set; }

        /// <inheritdoc />
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            OverviewStore? store = null;
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                _resolvedDirectory = ApplicationLocalPath.ResolveApplicationLocalPath(
                    _options.DataDirectory,
                    AppContext.BaseDirectory);
                store = await OverviewStore.OpenAsync(_resolvedDirectory, CreatePartitionDefaults(_resolvedDirectory))
                    .ConfigureAwait(false);
                await VerifyOwnedPartitionsAsync(store, cancellationToken).ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                await store.RecoverExistingPartitionsAsync().ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                _store = store;
                Interlocked.Exchange(ref _storeDisposed, 0);
                _holder.Publish(store);
                HostingLogMessages.StoreOpened(_logger, store.DataDirectory);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                Interlocked.Exchange(ref _started, 0);
                HostingLogMessages.StoreOpenFailed(_logger, ex, _resolvedDirectory);
                await DisposeOpenedStoreAsync(store).ConfigureAwait(false);
                throw;
            }
            catch (OperationCanceledException)
            {
                Interlocked.Exchange(ref _started, 0);
                await DisposeOpenedStoreAsync(store).ConfigureAwait(false);
                throw;
            }
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            _holder.Clear();
            await DisposeOpenedStoreAsync(_store).ConfigureAwait(false);
            _store = null;
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            _holder.Clear();
            await DisposeOpenedStoreAsync(_store).ConfigureAwait(false);
            _store = null;
        }

        private PartitionOptions CreatePartitionDefaults(string dataDirectory) =>
            new()
            {
                Directory = dataDirectory,
                MaxPendingRecords = _options.MaxPendingRecords,
                CommitInterval = TimeSpan.FromMilliseconds(_options.CommitIntervalMs),
                MaxSegmentBytes = _options.MaxSegmentBytes,
                MaxPendingBatches = _options.MaxPendingBatches,
                MaxPendingBytes = _options.MaxPendingBytes,
                Placement = _placement,
            };

        private async Task VerifyOwnedPartitionsAsync(OverviewStore store, CancellationToken cancellationToken)
        {
            var partitionsRoot = Path.Combine(store.DataDirectory, "partitions");
            if (!Directory.Exists(partitionsRoot))
            {
                return;
            }

            foreach (var directory in Directory.EnumerateDirectories(partitionsRoot))
            {
                cancellationToken.ThrowIfCancellationRequested();
                var name = Path.GetFileName(directory);
                if (name.Length != 16
                    || !ulong.TryParse(name, System.Globalization.NumberStyles.HexNumber, System.Globalization.CultureInfo.InvariantCulture, out var partitionId))
                {
                    continue;
                }

                await _placement.EnsureLocalOwnerAsync(partitionId, cancellationToken).ConfigureAwait(false);
            }
        }

        private async Task DisposeOpenedStoreAsync(OverviewStore? store)
        {
            if (store is null || Interlocked.Exchange(ref _storeDisposed, 1) == 1)
            {
                return;
            }

            try
            {
                await _disposeStore(store).ConfigureAwait(false);
                DisposeCount++;
                HostingLogMessages.StoreDisposed(_logger, store.DataDirectory);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                HostingLogMessages.StoreDisposeFailed(_logger, ex, store.DataDirectory);
                throw;
            }
        }
    }
}

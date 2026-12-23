using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Storage
{
    /// <summary>
    /// Periodically measures hot spool and publishes Reader-compatible JBOD capacity from the
    /// authoritative volume registry.
    /// </summary>
    /// <remarks>
    /// Advertised <see cref="StorageCapacitySnapshot"/> is the JBOD aggregate of volumes in
    /// <see cref="StorageVolumeState.Healthy"/> only (<c>totalBytes</c>/<c>usedBytes</c>/
    /// <c>availableBytes</c>). Hot status is retained locally and is never published on
    /// <c>cache.broadcast</c>. Missing or failed volumes are excluded and do not fail host startup.
    /// Overflow during aggregation saturates to <see cref="long.MaxValue"/> rather than crashing the loop.
    /// </remarks>
    public sealed class StorageCapacityMonitorService : IApplicationService
    {
        /// <summary>Bound StorageSpool options (hot path, JBOD entries, sample interval).</summary>
        private readonly IOptions<StorageSpoolOptions> _options;
        /// <summary>Filesystem capacity probe used for the hot spool directory.</summary>
        private readonly IFileSystemCapacityProbe _probe;
        /// <summary>Authoritative volume registry supplying Healthy-JBOD advertised capacity.</summary>
        private readonly IStorageVolumeRegistry _volumeRegistry;
        /// <summary>Thread-safe snapshot holder consumed by the advertisement publisher.</summary>
        private readonly StorageCapacitySnapshotState _state;
        /// <summary>Structured logger for capacity samples and path diagnostics.</summary>
        private readonly ILogger<StorageCapacityMonitorService> _logger;
        /// <summary>Previous hot-path availability for edge-triggered path diagnostics; null before first sample.</summary>
        private bool? _hotPreviouslyAvailable;
        /// <summary>Linked CTS cancelled when the monitor stops; ends the sample loop.</summary>
        private CancellationTokenSource? _shutdownCts;
        /// <summary>Background periodic sampling loop task; null when stopped.</summary>
        private Task? _loop;
        /// <summary>0 = not started / stopped; 1 = started.</summary>
        private int _started;
        /// <summary>Last advertised aggregate used to suppress unchanged capacity logs.</summary>
        private StorageCapacitySnapshot _lastAdvertised;

        /// <summary>Initializes the capacity monitor.</summary>
        /// <param name="options">Bound StorageSpool options (hot path, JBOD list, interval).</param>
        /// <param name="probe">Filesystem capacity probe for the hot directory.</param>
        /// <param name="volumeRegistry">Authoritative Healthy-JBOD capacity source.</param>
        /// <param name="state">Thread-safe snapshot holder consumed by the advertisement publisher.</param>
        /// <param name="logger">Structured capacity monitor logger.</param>
        public StorageCapacityMonitorService(
            IOptions<StorageSpoolOptions> options,
            IFileSystemCapacityProbe probe,
            IStorageVolumeRegistry volumeRegistry,
            StorageCapacitySnapshotState state,
            ILogger<StorageCapacityMonitorService> logger)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(probe);
            ArgumentNullException.ThrowIfNull(volumeRegistry);
            ArgumentNullException.ThrowIfNull(state);
            ArgumentNullException.ThrowIfNull(logger);
            _options = options;
            _probe = probe;
            _volumeRegistry = volumeRegistry;
            _state = state;
            _logger = logger;
        }

        /// <inheritdoc />
        public string Name => "StorageCapacityMonitor";

        /// <inheritdoc />
        public Task? Execution => _loop;

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return Task.CompletedTask;
            }

            var spool = _options.Value;
            StorageCapacityLogMessages.ConfigurationLoaded(
                _logger,
                spool.RWCache.Path,
                spool.RWCache.MaxBytes,
                spool.ROCache.Length);
            for (var i = 0; i < spool.ROCache.Length; i++)
            {
                StorageCapacityLogMessages.JbodPathConfigured(_logger, spool.ROCache[i].Path.Trim(), i);
            }

            StorageCapacityLogMessages.MonitorStarted(
                _logger,
                spool.RWCache.Path,
                spool.RWCache.MaxBytes,
                spool.ROCache.Length,
                (int)spool.MonitorInterval.TotalMilliseconds);

            MeasureAndPublish();
            _shutdownCts = new CancellationTokenSource();
            _loop = RunAsync(_shutdownCts.Token);
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            var cts = _shutdownCts;
            if (cts is not null)
            {
                try
                {
                    await cts.CancelAsync().ConfigureAwait(false);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }

            if (_loop is not null)
            {
                try
                {
                    await _loop.ConfigureAwait(false);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }

            cts?.Dispose();
            Interlocked.Exchange(ref _started, 0);
            StorageCapacityLogMessages.MonitorStopped(_logger);
        }

        /// <summary>Forces one measurement (tests).</summary>
        /// <returns>The published <see cref="StorageCapacityMonitorSnapshot"/>.</returns>
        internal StorageCapacityMonitorSnapshot MeasureOnce() => MeasureAndPublish();

        /// <summary>Periodic measure loop until <paramref name="cancellationToken"/> cancels.</summary>
        /// <param name="cancellationToken">Shutdown token that ends the delay loop.</param>
        private async Task RunAsync(CancellationToken cancellationToken)
        {
            var interval = _options.Value.MonitorInterval;
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(interval, cancellationToken).ConfigureAwait(false);
                    MeasureAndPublish();
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Cancellation is the expected outcome of this wait.
            }
        }

        /// <summary>
        /// Probes hot spool, aggregates Healthy JBOD capacity, and publishes to
        /// <see cref="StorageCapacitySnapshotState"/>.
        /// </summary>
        /// <returns>Full monitor snapshot including local hot status and advertised aggregate.</returns>
        private StorageCapacityMonitorSnapshot MeasureAndPublish()
        {
            var spool = _options.Value;
            var hotProbe = _probe.Probe(spool.RWCache.Path);
            TrackHotAvailability(spool.RWCache.Path, hotProbe);
            var hot = StorageCapacityAggregator.BuildHotStatus(spool.RWCache.Path, spool.RWCache.MaxBytes, hotProbe);

            var jbodStatuses = _volumeRegistry.GetCapacityStatuses();
            var availableCount = 0;
            var unavailableCount = 0;
            foreach (var entry in jbodStatuses)
            {
                if (entry.IncludedInAggregate && entry.Available)
                {
                    availableCount++;
                }
                else
                {
                    unavailableCount++;
                }
            }

            StorageCapacitySnapshot advertised;
            try
            {
                advertised = StorageCapacityAggregator.AggregateJbod(jbodStatuses);
            }
            catch (OverflowException)
            {
                advertised = new StorageCapacitySnapshot(long.MaxValue, long.MaxValue, long.MaxValue);
            }

            var snapshot = new StorageCapacityMonitorSnapshot(
                advertised,
                hot,
                jbodStatuses,
                DateTimeOffset.UtcNow);
            _state.Publish(snapshot);

            if (advertised != _lastAdvertised)
            {
                StorageCapacityLogMessages.CapacityChanged(
                    _logger,
                    advertised.TotalBytes,
                    advertised.UsedBytes,
                    advertised.AvailableBytes,
                    availableCount,
                    unavailableCount);
                _lastAdvertised = advertised;
            }

            return snapshot;
        }

        /// <summary>
        /// Emits edge-triggered hot-path unavailable / available-again diagnostics.
        /// </summary>
        /// <param name="path">Configured hot directory.</param>
        /// <param name="probe">Latest hot filesystem probe result.</param>
        private void TrackHotAvailability(string path, FileSystemCapacity probe)
        {
            var key = path.Trim();
            var previously = _hotPreviouslyAvailable;
            _hotPreviouslyAvailable = probe.Available;

            if (!probe.Available)
            {
                if (previously is null or true)
                {
                    StorageCapacityLogMessages.PathUnavailable(
                        _logger,
                        key,
                        "hot",
                        probe.Error ?? "unavailable");
                }

                return;
            }

            if (previously == false)
            {
                StorageCapacityLogMessages.PathAvailableAgain(
                    _logger,
                    key,
                    "hot",
                    probe.TotalBytes,
                    probe.AvailableBytes);
            }
        }
    }
}

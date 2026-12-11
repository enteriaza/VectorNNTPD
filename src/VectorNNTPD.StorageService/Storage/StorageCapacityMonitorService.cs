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
    /// <see cref="StorageVolumeState.Healthy"/> only. Hot status is retained locally. Missing or
    /// failed volumes are excluded and do not fail host startup.
    /// </remarks>
    public sealed class StorageCapacityMonitorService : IApplicationService
    {
        private readonly IOptions<StorageSpoolOptions> _options;
        private readonly IFileSystemCapacityProbe _probe;
        private readonly IStorageVolumeRegistry _volumeRegistry;
        private readonly StorageCapacitySnapshotState _state;
        private readonly ILogger<StorageCapacityMonitorService> _logger;
        private bool? _hotPreviouslyAvailable;
        private CancellationTokenSource? _shutdownCts;
        private Task? _loop;
        private int _started;
        private StorageCapacitySnapshot _lastAdvertised;

        /// <summary>Initializes the capacity monitor.</summary>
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
                spool.Hot.Directory,
                spool.Hot.MaxBytes,
                spool.Jbod.Length);
            for (var i = 0; i < spool.Jbod.Length; i++)
            {
                StorageCapacityLogMessages.JbodPathConfigured(_logger, spool.Jbod[i].Path.Trim(), i);
            }

            StorageCapacityLogMessages.MonitorStarted(
                _logger,
                spool.Hot.Directory,
                spool.Hot.MaxBytes,
                spool.Jbod.Length,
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
                catch (Exception)
                {
                }
            }

            if (_loop is not null)
            {
                try
                {
                    await _loop.ConfigureAwait(false);
                }
                catch (Exception)
                {
                }
            }

            cts?.Dispose();
            Interlocked.Exchange(ref _started, 0);
            StorageCapacityLogMessages.MonitorStopped(_logger);
        }

        /// <summary>Forces one measurement (tests).</summary>
        internal StorageCapacityMonitorSnapshot MeasureOnce() => MeasureAndPublish();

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
            }
        }

        private StorageCapacityMonitorSnapshot MeasureAndPublish()
        {
            var spool = _options.Value;
            var hotProbe = _probe.Probe(spool.Hot.Directory);
            TrackHotAvailability(spool.Hot.Directory, hotProbe);
            var hot = StorageCapacityAggregator.BuildHotStatus(spool.Hot.Directory, spool.Hot.MaxBytes, hotProbe);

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

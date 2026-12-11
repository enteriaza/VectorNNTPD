using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Storage
{
    /// <summary>
    /// Periodically measures hot and JBOD filesystems and publishes a Reader-compatible aggregate.
    /// </summary>
    /// <remarks>
    /// Advertised <see cref="StorageCapacitySnapshot"/> is the JBOD aggregate only (Reader contract
    /// has no hot-spool fields). Hot status is retained locally. Unavailable JBOD paths are logged
    /// and excluded from the aggregate; they do not fail host startup.
    /// </remarks>
    public sealed class StorageCapacityMonitorService : IApplicationService
    {
        private readonly IOptions<StorageSpoolOptions> _options;
        private readonly IFileSystemCapacityProbe _probe;
        private readonly StorageCapacitySnapshotState _state;
        private readonly ILogger<StorageCapacityMonitorService> _logger;
        private readonly Dictionary<string, bool> _pathAvailability = new(StringComparer.OrdinalIgnoreCase);
        private CancellationTokenSource? _shutdownCts;
        private Task? _loop;
        private int _started;
        private StorageCapacitySnapshot _lastAdvertised;

        /// <summary>Initializes the capacity monitor.</summary>
        public StorageCapacityMonitorService(
            IOptions<StorageSpoolOptions> options,
            IFileSystemCapacityProbe probe,
            StorageCapacitySnapshotState state,
            ILogger<StorageCapacityMonitorService> logger)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(probe);
            ArgumentNullException.ThrowIfNull(state);
            ArgumentNullException.ThrowIfNull(logger);
            _options = options;
            _probe = probe;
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
            TrackAvailability(spool.Hot.Directory, "hot", hotProbe);
            var hot = StorageCapacityAggregator.BuildHotStatus(spool.Hot.Directory, spool.Hot.MaxBytes, hotProbe);

            var jbodStatuses = new List<JbodSpoolCapacityStatus>(spool.Jbod.Length);
            var availableCount = 0;
            var unavailableCount = 0;
            foreach (var entry in spool.Jbod)
            {
                var probe = _probe.Probe(entry.Path);
                TrackAvailability(entry.Path, "jbod", probe);
                if (probe.Available)
                {
                    availableCount++;
                    jbodStatuses.Add(new JbodSpoolCapacityStatus(
                        entry.Path.Trim(),
                        Available: true,
                        probe.TotalBytes,
                        probe.UsedBytes,
                        probe.AvailableBytes,
                        probe.VolumeKey,
                        IncludedInAggregate: true,
                        Error: null));
                }
                else
                {
                    unavailableCount++;
                    jbodStatuses.Add(new JbodSpoolCapacityStatus(
                        entry.Path.Trim(),
                        Available: false,
                        0,
                        0,
                        0,
                        probe.VolumeKey,
                        IncludedInAggregate: false,
                        probe.Error));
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

        private void TrackAvailability(string path, string role, FileSystemCapacity probe)
        {
            var key = path.Trim();
            var known = _pathAvailability.TryGetValue(key, out var previouslyAvailable);
            _pathAvailability[key] = probe.Available;

            if (!probe.Available)
            {
                if (!known || previouslyAvailable)
                {
                    StorageCapacityLogMessages.PathUnavailable(
                        _logger,
                        key,
                        role,
                        probe.Error ?? "unavailable");
                }

                return;
            }

            if (known && !previouslyAvailable)
            {
                StorageCapacityLogMessages.PathAvailableAgain(
                    _logger,
                    key,
                    role,
                    probe.TotalBytes,
                    probe.AvailableBytes);
            }
        }
    }
}

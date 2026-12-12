using System.Collections.Concurrent;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>
    /// Periodically discovers physical disks and collects native SMART / NVMe health information.
    /// </summary>
    /// <remarks>
    /// Starts after volume identity is available. Collection failures never block other devices or
    /// erase the last successful observation. Does not run self-tests or mutate disks.
    /// In-flight collections capture an immutable identity/generation epoch and revalidate before
    /// applying results so late responses cannot affect a replacement disk.
    /// </remarks>
    public sealed class SmartMonitoringService : IApplicationService
    {
        private readonly IOptions<StorageSmartOptions> _options;
        private readonly ISmartDeviceDiscovery _discovery;
        private readonly ISmartDeviceCollector _collector;
        private readonly ISmartObservationStore _history;
        private readonly SmartVolumeHealthPolicy _volumePolicy;
        private readonly StorageVolumeRegistry _volumes;
        private readonly ILogger<SmartMonitoringService> _logger;
        private readonly TimeProvider _time;
        private readonly SmartTransportFailureBackoff _backoff;
        private readonly ConcurrentDictionary<string, byte> _inFlight = new(StringComparer.Ordinal);
        private CancellationTokenSource? _shutdownCts;
        private Task? _loop;
        private int _started;
        private readonly Dictionary<string, SmartHealthState> _lastHealth = new(StringComparer.Ordinal);

        /// <summary>Creates the monitoring service.</summary>
        public SmartMonitoringService(
            IOptions<StorageSmartOptions> options,
            ISmartDeviceDiscovery discovery,
            ISmartDeviceCollector collector,
            ISmartObservationStore history,
            SmartVolumeHealthPolicy volumePolicy,
            StorageVolumeRegistry volumes,
            ILogger<SmartMonitoringService> logger,
            TimeProvider? timeProvider = null)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(discovery);
            ArgumentNullException.ThrowIfNull(collector);
            ArgumentNullException.ThrowIfNull(history);
            ArgumentNullException.ThrowIfNull(volumePolicy);
            ArgumentNullException.ThrowIfNull(volumes);
            ArgumentNullException.ThrowIfNull(logger);
            _options = options;
            _discovery = discovery;
            _collector = collector;
            _history = history;
            _volumePolicy = volumePolicy;
            _volumes = volumes;
            _logger = logger;
            _time = timeProvider ?? TimeProvider.System;
            var smart = options.Value;
            _backoff = new SmartTransportFailureBackoff(
                smart.TransportFailureBackoffInitial,
                smart.TransportFailureBackoffMaximum,
                _time);
        }

        /// <inheritdoc />
        public string Name => "SmartMonitoring";

        /// <inheritdoc />
        public Task? Execution => _loop;

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return Task.CompletedTask;
            }

            var options = _options.Value;
            SmartLogMessages.Started(
                _logger,
                options.Enabled,
                _discovery.PlatformName,
                (int)options.MonitoringInterval.TotalMilliseconds,
                options.MaxConcurrentCollections);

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
            SmartLogMessages.Stopped(_logger);
        }

        /// <summary>Forces one collection cycle (tests).</summary>
        internal Task PollOnceAsync(CancellationToken cancellationToken) => PollAsync(cancellationToken);

        private async Task RunAsync(CancellationToken cancellationToken)
        {
            var options = _options.Value;
            try
            {
                if (options.Enabled)
                {
                    await PollAsync(cancellationToken).ConfigureAwait(false);
                }

                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(options.MonitoringInterval, cancellationToken).ConfigureAwait(false);
                    if (!options.Enabled)
                    {
                        continue;
                    }

                    await PollAsync(cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        private async Task PollAsync(CancellationToken cancellationToken)
        {
            IReadOnlyList<SmartDevice> devices;
            try
            {
                devices = _discovery.Discover(cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                SmartLogMessages.CollectionFailed(_logger, "discovery", SmartCollectionStatus.Failed.ToString(), ex.Message);
                return;
            }

            devices = SmartPhysicalIdentity.IsolateDuplicateIdentities(devices);

            var activeKeys = new HashSet<string>(StringComparer.Ordinal);
            foreach (var device in devices)
            {
                var key = SmartPhysicalIdentity.ResolveHistoryKey(
                    device.Identity,
                    device.CorrelatedVolumeId,
                    device.CorrelatedGeneration);
                activeKeys.Add(key);
                SmartLogMessages.DeviceDiscovered(
                    _logger,
                    key,
                    device.Identity.Protocol.ToString(),
                    device.Identity.DevicePath,
                    device.CorrelatedVolumeId,
                    device.CorrelatedGeneration);
            }

            _backoff.RetainOnly(activeKeys);

            using var gate = new SemaphoreSlim(_options.Value.MaxConcurrentCollections);
            var tasks = devices.Select(device => CollectOneAsync(device, gate, cancellationToken));
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }

        private async Task CollectOneAsync(
            SmartDevice device,
            SemaphoreSlim gate,
            CancellationToken cancellationToken)
        {
            // Immutable epoch for this in-flight collection (late-result / replacement isolation).
            var epoch = new CollectionEpoch(
                HistoryKey: SmartPhysicalIdentity.ResolveHistoryKey(
                    device.Identity,
                    device.CorrelatedVolumeId,
                    device.CorrelatedGeneration),
                DurableKey: device.Identity.DurableKey,
                Confidence: SmartPhysicalIdentity.Classify(device.Identity),
                VolumeId: device.CorrelatedVolumeId,
                Generation: device.CorrelatedGeneration,
                DevicePath: device.Identity.DevicePath);

            if (!_inFlight.TryAdd(epoch.HistoryKey, 0))
            {
                return;
            }

            try
            {
                if (_backoff.ShouldSkip(epoch.HistoryKey, out var remaining))
                {
                    SmartLogMessages.CollectionBackoffSkipped(
                        _logger,
                        epoch.HistoryKey,
                        (int)Math.Ceiling(remaining.TotalMilliseconds),
                        _backoff.GetConsecutiveFailures(epoch.HistoryKey));
                    return;
                }

                await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    // Re-check after acquiring the concurrency gate (no overlapping collect for this key).
                    if (_backoff.ShouldSkip(epoch.HistoryKey, out remaining))
                    {
                        SmartLogMessages.CollectionBackoffSkipped(
                            _logger,
                            epoch.HistoryKey,
                            (int)Math.Ceiling(remaining.TotalMilliseconds),
                            _backoff.GetConsecutiveFailures(epoch.HistoryKey));
                        return;
                    }

                    SmartHealthSnapshot? previousSnapshot = null;
                    var previousObs = _history.GetLatestSuccessful(
                        epoch.HistoryKey,
                        epoch.VolumeId,
                        epoch.Generation);
                    // Rebuild a minimal previous snapshot for trend evaluation from stored counters.
                    // Generation-scoped: predecessor lineage never feeds replacement trends.
                    // Reasons are required so temperature hysteresis survives process restart.
                    if (previousObs?.Health is { } prevHealth)
                    {
                        previousSnapshot = new SmartHealthSnapshot
                        {
                            Health = prevHealth,
                            Protocol = device.Identity.Protocol,
                            CollectedAtUtc = previousObs.AtUtc,
                            AtaAttributes = previousObs.AtaCounters is null
                                ? []
                                : previousObs.AtaCounters.Select(static kv =>
                                    new SmartAttribute(
                                        Id: ParseAttributeId(kv.Key),
                                        Current: 0,
                                        Worst: 0,
                                        Threshold: null,
                                        Raw: kv.Value,
                                        Flags: 0,
                                        Name: kv.Key)).ToArray(),
                            NvmeMediaErrors = previousObs.NvmeMediaErrors,
                            TemperatureCelsius = previousObs.TemperatureCelsius,
                            Reasons = previousObs.Reasons,
                            ConditionCategory = previousObs.ConditionCategory ?? SmartConditionCategory.None,
                        };
                    }

                    using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                    timeoutCts.CancelAfter(_options.Value.DeviceCollectionTimeout);
                    SmartCollectionResult result;
                    try
                    {
                        result = await _collector.CollectAsync(
                                device,
                                previousSnapshot,
                                _options.Value.DeviceCollectionTimeout,
                                timeoutCts.Token)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                    {
                        result = new SmartCollectionResult
                        {
                            Identity = device.Identity,
                            Status = SmartCollectionStatus.Timeout,
                            Duration = _options.Value.DeviceCollectionTimeout,
                            CompletedAtUtc = _time.GetUtcNow(),
                            ErrorDetail = "Device collection timeout.",
                            CorrelatedVolumeId = epoch.VolumeId,
                            CorrelatedGeneration = epoch.Generation,
                        };
                    }

                    if (!TryRevalidateEpoch(epoch, out var runtime))
                    {
                        SmartLogMessages.CollectionFailed(
                            _logger,
                            epoch.HistoryKey,
                            "EpochInvalidated",
                            "Collection epoch invalidated (replacement, generation change, or identity change).");
                        return;
                    }

                    if (result.Status == SmartCollectionStatus.Succeeded && result.Snapshot is not null)
                    {
                        _backoff.RecordSuccess(epoch.HistoryKey);
                        SmartLogMessages.CollectionCompleted(
                            _logger,
                            epoch.HistoryKey,
                            result.Status.ToString(),
                            result.Snapshot.Health.ToString(),
                            (int)result.Duration.TotalMilliseconds,
                            epoch.VolumeId);

                        if (_lastHealth.TryGetValue(epoch.HistoryKey, out var prior) && prior != result.Snapshot.Health)
                        {
                            SmartLogMessages.HealthChanged(
                                _logger,
                                epoch.HistoryKey,
                                prior.ToString(),
                                result.Snapshot.Health.ToString(),
                                epoch.VolumeId,
                                string.Join("; ", result.Snapshot.Reasons));
                        }

                        _lastHealth[epoch.HistoryKey] = result.Snapshot.Health;
                        try
                        {
                            _history.Append(ToObservation(epoch, result));
                        }
                        catch (Exception ex)
                        {
                            SmartLogMessages.HistoryPersistFailed(_logger, epoch.HistoryKey, ex.Message);
                        }

                        _volumePolicy.TryApply(
                            epoch.VolumeId,
                            epoch.Generation,
                            result.Snapshot,
                            _time.GetUtcNow(),
                            epoch.DurableKey);
                    }
                    else
                    {
                        _backoff.RecordFailure(epoch.HistoryKey);
                        SmartLogMessages.CollectionFailed(
                            _logger,
                            epoch.HistoryKey,
                            result.Status.ToString(),
                            result.ErrorDetail);
                        try
                        {
                            _history.Append(ToObservation(epoch, result));
                        }
                        catch (Exception ex)
                        {
                            SmartLogMessages.HistoryPersistFailed(_logger, epoch.HistoryKey, ex.Message);
                        }

                        // Retain last successful observation; mark stale. No volume-state change.
                        _history.MarkStale(epoch.HistoryKey);
                        _ = runtime;
                    }
                }
                finally
                {
                    gate.Release();
                }
            }
            finally
            {
                _inFlight.TryRemove(epoch.HistoryKey, out _);
            }
        }

        private bool TryRevalidateEpoch(CollectionEpoch epoch, out StorageVolumeRuntime? runtime)
        {
            runtime = null;
            if (string.IsNullOrWhiteSpace(epoch.VolumeId)
                || !StorageVolumeId.TryParse(epoch.VolumeId, out var volumeId)
                || volumeId is null)
            {
                return SmartPhysicalIdentity.IsEpochStillValid(
                    runtime: null,
                    epoch.Generation,
                    epoch.DurableKey,
                    epoch.VolumeId);
            }

            if (!_volumes.TryGet(volumeId.Value, out runtime) || runtime is null)
            {
                return false;
            }

            return SmartPhysicalIdentity.IsEpochStillValid(
                runtime,
                epoch.Generation,
                epoch.DurableKey,
                epoch.VolumeId);
        }

        private static SmartObservation ToObservation(CollectionEpoch epoch, SmartCollectionResult result)
        {
            Dictionary<string, ulong>? counters = null;
            if (result.Snapshot?.AtaAttributes is { Count: > 0 } attrs)
            {
                counters = new Dictionary<string, ulong>(StringComparer.Ordinal);
                foreach (var attribute in attrs)
                {
                    var name = attribute.Name ?? ("id" + attribute.Id);
                    counters[name] = attribute.Raw;
                }
            }

            return new SmartObservation
            {
                SchemaVersion = SmartPhysicalIdentity.ObservationSchemaVersion,
                DeviceKey = epoch.HistoryKey,
                AtUtc = result.CompletedAtUtc,
                CollectionStatus = result.Status,
                Health = result.Snapshot?.Health,
                ConditionCategory = result.Snapshot?.ConditionCategory,
                IdentityConfidence = epoch.Confidence,
                DurableKey = epoch.DurableKey,
                VolumeId = epoch.VolumeId,
                Generation = epoch.Generation,
                TemperatureCelsius = result.Snapshot?.TemperatureCelsius,
                AtaCounters = counters,
                NvmeMediaErrors = result.Snapshot?.NvmeMediaErrors,
                Stale = result.Status != SmartCollectionStatus.Succeeded,
                Reasons = result.Snapshot?.Reasons.ToList() ?? [],
            };
        }

        private static byte ParseAttributeId(string name) => name switch
        {
            "ReallocatedSectorCount" => AtaSmartParser.AttributeIds.ReallocatedSectorCount,
            "CurrentPendingSector" => AtaSmartParser.AttributeIds.CurrentPendingSector,
            "OfflineUncorrectable" => AtaSmartParser.AttributeIds.OfflineUncorrectable,
            "UdmaCrcErrorCount" => AtaSmartParser.AttributeIds.UdmaCrcErrorCount,
            "Temperature" => AtaSmartParser.AttributeIds.Temperature,
            _ when name.StartsWith("id", StringComparison.Ordinal)
                && byte.TryParse(name.AsSpan(2), out var id) => id,
            _ => 0,
        };

        private readonly record struct CollectionEpoch(
            string HistoryKey,
            string? DurableKey,
            SmartIdentityConfidence Confidence,
            string? VolumeId,
            int? Generation,
            string? DevicePath);
    }
}

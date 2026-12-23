using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>
    /// Discovers, validates, and recovers JBOD volumes; owns authoritative operational state.
    /// </summary>
    /// <remarks>
    /// Starts before <see cref="StorageCapacityMonitorService"/>. A missing disk does not fail
    /// host startup. Capacity advertisements consume registry state, not raw path probes alone.
    /// </remarks>
    public sealed class StorageVolumeHealthMonitorService : IApplicationService
    {
        /// <summary>Spool/volume monitoring options.</summary>
        private readonly IOptions<StorageSpoolOptions> _options;
        /// <summary>Authoritative inventory store (StorageMetadataDB path for diagnostics).</summary>
        private readonly IStorageVolumeInventoryStore _inventoryStore;
        /// <summary>Authoritative volume registry.</summary>
        private readonly StorageVolumeRegistry _registry;
        /// <summary>Platform device/filesystem discovery.</summary>
        private readonly IStorageDeviceDiscovery _discovery;
        /// <summary>Bounded staged recovery coordinator.</summary>
        private readonly StorageVolumeRecoveryCoordinator _recovery;
        /// <summary>Structured logger.</summary>
        private readonly ILogger<StorageVolumeHealthMonitorService> _logger;
        /// <summary>Clock for state timestamps (injectable in tests).</summary>
        private readonly TimeProvider _time;
        /// <summary>Consecutive transient failures before Suspect to Missing.</summary>
        private readonly int _transientFailureThreshold;
        /// <summary>Cancels the monitor loop on stop.</summary>
        private CancellationTokenSource? _shutdownCts;
        /// <summary>Background evaluation loop task.</summary>
        private Task? _loop;
        /// <summary>Start-once flag (0/1).</summary>
        private int _started;

        /// <summary>Creates the health monitor.</summary>
        public StorageVolumeHealthMonitorService(
            IOptions<StorageSpoolOptions> options,
            IStorageVolumeInventoryStore inventoryStore,
            StorageVolumeRegistry registry,
            IStorageDeviceDiscovery discovery,
            StorageVolumeRecoveryCoordinator recovery,
            ILogger<StorageVolumeHealthMonitorService> logger,
            TimeProvider? timeProvider = null)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(inventoryStore);
            ArgumentNullException.ThrowIfNull(registry);
            ArgumentNullException.ThrowIfNull(discovery);
            ArgumentNullException.ThrowIfNull(recovery);
            ArgumentNullException.ThrowIfNull(logger);
            _options = options;
            _inventoryStore = inventoryStore;
            _registry = registry;
            _discovery = discovery;
            _recovery = recovery;
            _logger = logger;
            _time = timeProvider ?? TimeProvider.System;
            _transientFailureThreshold = options.Value.VolumeTransientFailureThreshold <= 0
                ? StorageSpoolOptions.DefaultVolumeTransientFailureThreshold
                : options.Value.VolumeTransientFailureThreshold;
        }

        /// <inheritdoc />
        public string Name => "StorageVolumeHealthMonitor";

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
            var utcNow = _time.GetUtcNow();
            _registry.InitializeFromConfiguration(spool, utcNow);
            StorageVolumeLogMessages.InventoryInitialized(
                _logger,
                _inventoryStore.InventoryFilePath,
                _registry.Snapshot().Count,
                _discovery.PlatformName,
                _discovery.SupportsPhysicalIdentity);

            EvaluateAll();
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

            _registry.Gates.BeginShutdown();
            try
            {
                await _registry.Gates.DrainAllAsync(
                        TimeSpan.FromSeconds(5),
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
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

            try
            {
                _registry.Persist();
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }

            cts?.Dispose();
            Interlocked.Exchange(ref _started, 0);
            StorageVolumeLogMessages.MonitorStopped(_logger);
        }

        /// <summary>Forces one evaluation cycle (tests).</summary>
        internal void EvaluateOnce() => EvaluateAll();

        /// <summary>Periodic evaluation loop until cancellation.</summary>
        /// <param name="cancellationToken">Shutdown token.</param>
        private async Task RunAsync(CancellationToken cancellationToken)
        {
            var interval = _options.Value.MonitorInterval;
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(interval, cancellationToken).ConfigureAwait(false);
                    EvaluateAll();
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Cancellation is the expected outcome of this wait.
            }
        }

        /// <summary>Evaluates every volume and controller domain once.</summary>
        private void EvaluateAll()
        {
            var utcNow = _time.GetUtcNow();
            foreach (var volume in _registry.Snapshot())
            {
                EvaluateVolume(volume, utcNow);
            }

            var memberStates = _registry.Snapshot()
                .ToDictionary(static v => v.VolumeId.Value, static v => v.State, StringComparer.Ordinal);
            foreach (var controller in _registry.Controllers.Snapshot())
            {
                var state = _registry.Controllers.Evaluate(controller.ControllerId, memberStates, utcNow);
                if (state is StorageControllerState.ResetDetected or StorageControllerState.Rediscovering
                    or StorageControllerState.Degraded or StorageControllerState.Failed)
                {
                    StorageVolumeLogMessages.ControllerEvent(
                        _logger,
                        controller.ControllerId,
                        state.ToString(),
                        controller.MemberVolumeIds.Count);
                }

                if (state is StorageControllerState.ResetDetected)
                {
                    _registry.Controllers.BeginRecovery(controller.ControllerId, utcNow);
                    using var loopEnumerator47 = (controller.MemberVolumeIds).GetEnumerator();
                    while (loopEnumerator47.MoveNext())
                    {
                        var volumeIdText = loopEnumerator47.Current;
                        if (StorageVolumeId.TryParse(volumeIdText, out var volumeId) && volumeId is not null)
                        {
                            var runtime = _registry.GetRequired(volumeId.Value);
                            if (runtime.State is StorageVolumeState.Healthy or StorageVolumeState.Degraded)
                            {
                                TransitionLogged(runtime, StorageVolumeState.Suspect, utcNow, "controller-reset");
                            }
                        }
                    }
                }
            }

            var metrics = _registry.GetMetrics();
            StorageVolumeLogMessages.HealthMetrics(
                _logger,
                metrics.Configured,
                metrics.Healthy,
                metrics.Degraded,
                metrics.Missing,
                metrics.Failed,
                metrics.Recovering,
                metrics.OutstandingIo,
                metrics.RejectedIo);
        }

        /// <summary>Discovers, recovers, or validates one volume.</summary>
        /// <param name="runtime">Volume runtime.</param>
        /// <param name="utcNow">Evaluation timestamp.</param>
        private void EvaluateVolume(StorageVolumeRuntime runtime, DateTimeOffset utcNow)
        {
            if (runtime.State is StorageVolumeState.Offline or StorageVolumeState.Provisioning)
            {
                return;
            }

            if (runtime.State is StorageVolumeState.Unconfigured)
            {
                TransitionLogged(runtime, StorageVolumeState.Discovering, utcNow, "startup");
            }

            if (runtime.State is StorageVolumeState.Missing or StorageVolumeState.Suspect)
            {
                var recovery = _recovery.TryRecover(runtime.VolumeId, utcNow);
                StorageVolumeLogMessages.Recovery(
                    _logger,
                    runtime.VolumeId.Value,
                    runtime.Generation,
                    recovery.ToString());
                if (recovery == StorageVolumeRecoveryResult.Recovering)
                {
                    return;
                }
            }

            if (runtime.State is StorageVolumeState.Recovering)
            {
                // Second clean cycle promotes to Healthy.
                var observation = Observe(runtime);
                if (observation.Present
                    && !observation.UnexpectedDevice
                    && observation.Filesystem is { Available: true, IsMountPoint: true }
                    && ValidateAgainstInventory(runtime, observation, out _))
                {
                    runtime.UpdateDiscovery(
                        observation.Physical,
                        observation.Filesystem,
                        observation.Physical.ControllerId,
                        utcNow);
                    runtime.ClearTransientFailures(utcNow);
                    if (_recovery.TryPromoteHealthy(runtime.VolumeId, utcNow))
                    {
                        StorageVolumeLogMessages.VolumeHealthy(
                            _logger,
                            runtime.VolumeId.Value,
                            runtime.Generation,
                            observation.Filesystem.NormalizedUuid,
                            observation.Filesystem.TotalBytes,
                            observation.Filesystem.AvailableBytes);
                        _registry.Persist();
                    }
                }

                return;
            }

            if (runtime.State is StorageVolumeState.Discovering or StorageVolumeState.Present
                or StorageVolumeState.Validating or StorageVolumeState.Healthy or StorageVolumeState.Degraded
                or StorageVolumeState.Failed or StorageVolumeState.ReplacementPending)
            {
                ValidateLive(runtime, utcNow);
            }
        }

        /// <summary>Live discovery/validation for Present through Healthy (and related) states.</summary>
        /// <param name="runtime">Volume runtime.</param>
        /// <param name="utcNow">Evaluation timestamp.</param>
        private void ValidateLive(StorageVolumeRuntime runtime, DateTimeOffset utcNow)
        {
            if (runtime.State is StorageVolumeState.Discovering)
            {
                TransitionLogged(runtime, StorageVolumeState.Present, utcNow, "discovered");
            }

            if (runtime.State is StorageVolumeState.Present)
            {
                TransitionLogged(runtime, StorageVolumeState.Validating, utcNow, "validate");
            }

            var observation = Observe(runtime);
            runtime.UpdateDiscovery(
                observation.Physical,
                observation.Filesystem,
                observation.Physical.ControllerId,
                utcNow);
            _registry.Controllers.Associate(runtime.ControllerId ?? observation.Physical.ControllerId, runtime.VolumeId);

            if (!_discovery.SupportsPhysicalIdentity
                && runtime.State is StorageVolumeState.Validating)
            {
                StorageVolumeLogMessages.WindowsPhysicalIdentityUnavailable(_logger, runtime.VolumeId.Value);
            }

            if (!observation.Present)
            {
                StorageVolumeLogMessages.VolumeMissing(
                    _logger,
                    runtime.VolumeId.Value,
                    runtime.Generation,
                    runtime.ConfiguredPath);
                var target = runtime.State is StorageVolumeState.Healthy or StorageVolumeState.Degraded
                    ? StorageVolumeState.Suspect
                    : StorageVolumeState.Missing;
                runtime.ReportFailure(
                    StorageVolumeFailureKind.DeviceMissing,
                    observation.Detail ?? "missing",
                    target,
                    utcNow,
                    transient: true);
                _registry.Gates.GetOrCreate(runtime.VolumeId).SetState(runtime.State);
                if (runtime.ConsecutiveTransientFailures >= _transientFailureThreshold
                    && runtime.State == StorageVolumeState.Suspect)
                {
                    TransitionLogged(runtime, StorageVolumeState.Missing, utcNow, "threshold-missing");
                }

                return;
            }

            if (observation.UnexpectedDevice)
            {
                StorageVolumeLogMessages.IdentityMismatch(
                    _logger,
                    runtime.VolumeId.Value,
                    runtime.Generation,
                    StorageVolumeFailureKind.UnexpectedReplacement.ToString(),
                    observation.Detail ?? "unexpected device");
                runtime.ReportFailure(
                    StorageVolumeFailureKind.UnexpectedReplacement,
                    observation.Detail ?? "unexpected device",
                    StorageVolumeState.ReplacementPending,
                    utcNow,
                    transient: false);
                _registry.Gates.GetOrCreate(runtime.VolumeId).SetState(runtime.State);
                _registry.Persist();
                return;
            }

            if (!ValidateAgainstInventory(runtime, observation, out var failure))
            {
                StorageVolumeLogMessages.IdentityMismatch(
                    _logger,
                    runtime.VolumeId.Value,
                    runtime.Generation,
                    failure.Kind.ToString(),
                    failure.Detail);
                runtime.ReportFailure(failure.Kind, failure.Detail, failure.Target, utcNow, failure.Transient);
                _registry.Gates.GetOrCreate(runtime.VolumeId).SetState(runtime.State);
                _registry.Persist();
                return;
            }

            // First successful bind captures expected identities into inventory.
            if (runtime.ExpectedFilesystemUuid is null || (!_discovery.SupportsPhysicalIdentity && runtime.ExpectedWwn is null))
            {
                runtime.BindExpectedIdentities(
                    observation.Physical.Wwn,
                    observation.Physical.SerialNumber,
                    observation.Filesystem?.NormalizedUuid,
                    observation.Filesystem?.FilesystemType,
                    observation.Physical.ControllerId);
            }

            if (StorageVolumeManifest.TryRead(runtime.ConfiguredPath, out var manifest, out var manifestError)
                && manifest is not null
                && !StorageVolumeManifest.MatchesInventory(manifest, runtime, out var mismatch))
            {
                runtime.ReportFailure(
                    StorageVolumeFailureKind.ManifestMismatch,
                    mismatch ?? manifestError ?? "manifest mismatch",
                    StorageVolumeState.Failed,
                    utcNow,
                    transient: false);
                _registry.Gates.GetOrCreate(runtime.VolumeId).SetState(runtime.State);
                _registry.Persist();
                return;
            }

            runtime.ClearTransientFailures(utcNow);
            var previous = runtime.State;
            // SMART environmental / media latch blocks Healthy in TryTransition; mount validation
            // must not clear those — SmartVolumeHealthPolicy owns SMART recovery.
            if (previous is StorageVolumeState.Validating or StorageVolumeState.Degraded
                or StorageVolumeState.Failed or StorageVolumeState.ReplacementPending)
            {
                TransitionLogged(runtime, StorageVolumeState.Healthy, utcNow, "validated");
            }
            else if (previous != StorageVolumeState.Healthy)
            {
                TransitionLogged(runtime, StorageVolumeState.Healthy, utcNow, "validated");
            }

            if (observation.Filesystem is not null
                && runtime.State == StorageVolumeState.Healthy)
            {
                StorageVolumeLogMessages.VolumeHealthy(
                    _logger,
                    runtime.VolumeId.Value,
                    runtime.Generation,
                    observation.Filesystem.NormalizedUuid,
                    observation.Filesystem.TotalBytes,
                    observation.Filesystem.AvailableBytes);
            }

            _registry.Persist();
        }

        /// <summary>Observes the device at the volume configured path against inventory expectations.</summary>
        /// <param name="runtime">Volume runtime.</param>
        /// <returns>Platform observation.</returns>
        private StorageDeviceObservation Observe(StorageVolumeRuntime runtime) =>
            _discovery.Observe(
                runtime.ConfiguredPath,
                runtime.ExpectedWwn,
                runtime.ExpectedSerial,
                runtime.ExpectedFilesystemUuid);

        /// <summary>Validates mount, filesystem, and physical identity against inventory bindings.</summary>
        /// <param name="runtime">Volume runtime with expected identities.</param>
        /// <param name="observation">Live observation.</param>
        /// <param name="failure">Classified failure when validation fails.</param>
        /// <returns><see langword="true"/> when the observation matches inventory.</returns>
        private static bool ValidateAgainstInventory(
            StorageVolumeRuntime runtime,
            StorageDeviceObservation observation,
            out (StorageVolumeFailureKind Kind, string Detail, StorageVolumeState Target, bool Transient) failure)
        {
            failure = default;
            if (observation.Filesystem is not { IsMountPoint: true })
            {
                failure = (
                    StorageVolumeFailureKind.MountIdentityMismatch,
                    observation.Detail ?? "not a mount point",
                    StorageVolumeState.Suspect,
                    true);
                return false;
            }

            if (observation.Filesystem is not { Available: true })
            {
                failure = (
                    StorageVolumeFailureKind.FilesystemUnavailable,
                    observation.Detail ?? "filesystem unavailable",
                    StorageVolumeState.Suspect,
                    true);
                return false;
            }

            if (runtime.ExpectedFilesystemUuid is not null
                && !string.Equals(
                    observation.Filesystem.NormalizedUuid,
                    runtime.ExpectedFilesystemUuid,
                    StringComparison.Ordinal))
            {
                failure = (
                    StorageVolumeFailureKind.FilesystemIdentityMismatch,
                    "filesystem UUID mismatch",
                    StorageVolumeState.ReplacementPending,
                    false);
                return false;
            }

            if ((runtime.ExpectedWwn is not null || runtime.ExpectedSerial is not null)
                && observation.Physical.Availability == PhysicalIdentityAvailability.Available
                && !observation.Physical.MatchesExpected(runtime.ExpectedWwn, runtime.ExpectedSerial))
            {
                failure = (
                    StorageVolumeFailureKind.PhysicalIdentityMismatch,
                    "physical identity mismatch",
                    StorageVolumeState.ReplacementPending,
                    false);
                return false;
            }

            // Health requires a durable filesystem identity at minimum.
            if (!observation.Filesystem.HasDurableKey
                && observation.Physical.Availability != PhysicalIdentityAvailability.Available)
            {
                failure = (
                    StorageVolumeFailureKind.FilesystemUnavailable,
                    "no durable filesystem or physical identity",
                    StorageVolumeState.Degraded,
                    true);
                return false;
            }

            return true;
        }

        /// <summary>Applies a registry transition and logs when the state changes.</summary>
        /// <param name="runtime">Volume runtime.</param>
        /// <param name="to">Target state.</param>
        /// <param name="utcNow">Transition timestamp.</param>
        /// <param name="detail">Non-secret transition detail.</param>
        private void TransitionLogged(
            StorageVolumeRuntime runtime,
            StorageVolumeState to,
            DateTimeOffset utcNow,
            string detail)
        {
            var from = runtime.State;
            if (!_registry.Transition(runtime.VolumeId, to, utcNow, detail))
            {
                return;
            }

            if (from != to)
            {
                StorageVolumeLogMessages.StateTransition(
                    _logger,
                    runtime.VolumeId.Value,
                    runtime.Generation,
                    from.ToString(),
                    to.ToString(),
                    runtime.Physical.Wwn,
                    runtime.ControllerId,
                    detail);
            }
        }
    }
}

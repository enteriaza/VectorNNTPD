namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>
    /// Conservative staged recovery after device/controller events.
    /// </summary>
    /// <remarks>
    /// Does not format disks, run fsck, rebuild data, or recursively scan articles.
    /// Recovery concurrency is bounded so a controller reset cannot unleash an I/O storm.
    /// </remarks>
    public sealed class StorageVolumeRecoveryCoordinator
    {
        /// <summary>Volume registry and gates.</summary>
        private readonly StorageVolumeRegistry _registry;
        /// <summary>Platform discovery used during rediscovery.</summary>
        private readonly IStorageDeviceDiscovery _discovery;
        /// <summary>Maximum simultaneous recovery attempts.</summary>
        private readonly int _maxConcurrentRecoveries;
        /// <summary>In-flight recovery count.</summary>
        private int _activeRecoveries;

        /// <summary>Creates the coordinator.</summary>
        public StorageVolumeRecoveryCoordinator(
            StorageVolumeRegistry registry,
            IStorageDeviceDiscovery discovery,
            int maxConcurrentRecoveries = 2)
        {
            ArgumentNullException.ThrowIfNull(registry);
            ArgumentNullException.ThrowIfNull(discovery);
            ArgumentOutOfRangeException.ThrowIfLessThan(maxConcurrentRecoveries, 1);
            _registry = registry;
            _discovery = discovery;
            _maxConcurrentRecoveries = maxConcurrentRecoveries;
        }

        /// <summary>Attempts staged recovery for one volume when a slot is available.</summary>
        public StorageVolumeRecoveryResult TryRecover(StorageVolumeId volumeId, DateTimeOffset utcNow)
        {
            var runtime = _registry.GetRequired(volumeId);
            if (runtime.State is not (StorageVolumeState.Missing or StorageVolumeState.Suspect
                or StorageVolumeState.Recovering or StorageVolumeState.Failed))
            {
                return StorageVolumeRecoveryResult.NotEligible;
            }

            var ticket = Interlocked.Increment(ref _activeRecoveries);
            if (ticket > _maxConcurrentRecoveries)
            {
                Interlocked.Decrement(ref _activeRecoveries);
                return StorageVolumeRecoveryResult.Throttled;
            }

            try
            {
                _registry.Transition(volumeId, StorageVolumeState.Present, utcNow, "recovery-rediscovery");
                _registry.Transition(volumeId, StorageVolumeState.Validating, utcNow, "recovery-validate");

                var observation = _discovery.Observe(
                    runtime.ConfiguredPath,
                    runtime.ExpectedWwn,
                    runtime.ExpectedSerial,
                    runtime.ExpectedFilesystemUuid);
                runtime.UpdateDiscovery(
                    observation.Physical,
                    observation.Filesystem,
                    observation.Physical.ControllerId,
                    utcNow);

                if (!observation.Present || observation.UnexpectedDevice)
                {
                    var kind = observation.UnexpectedDevice
                        ? StorageVolumeFailureKind.UnexpectedReplacement
                        : StorageVolumeFailureKind.DeviceMissing;
                    runtime.ReportFailure(
                        kind,
                        observation.Detail ?? "recovery failed",
                        observation.UnexpectedDevice
                            ? StorageVolumeState.ReplacementPending
                            : StorageVolumeState.Missing,
                        utcNow,
                        transient: !observation.UnexpectedDevice);
                    _registry.Gates.GetOrCreate(volumeId).SetState(runtime.State);
                    return StorageVolumeRecoveryResult.Failed;
                }

                if (observation.Filesystem is not { Available: true, IsMountPoint: true })
                {
                    runtime.ReportFailure(
                        StorageVolumeFailureKind.FilesystemUnavailable,
                        observation.Detail ?? "filesystem unavailable",
                        StorageVolumeState.Suspect,
                        utcNow,
                        transient: true);
                    _registry.Gates.GetOrCreate(volumeId).SetState(runtime.State);
                    return StorageVolumeRecoveryResult.Failed;
                }

                if (StorageVolumeManifest.TryRead(runtime.ConfiguredPath, out var manifest, out _)
                    && manifest is not null
                    && !StorageVolumeManifest.MatchesInventory(manifest, runtime, out var manifestError))
                {
                    runtime.ReportFailure(
                        StorageVolumeFailureKind.ManifestMismatch,
                        manifestError ?? "manifest mismatch",
                        StorageVolumeState.Failed,
                        utcNow,
                        transient: false);
                    _registry.Gates.GetOrCreate(volumeId).SetState(runtime.State);
                    return StorageVolumeRecoveryResult.Failed;
                }

                runtime.ClearTransientFailures(utcNow);
                _registry.Transition(volumeId, StorageVolumeState.Recovering, utcNow, "recovery-admit");
                // Gradual admission: remain Recovering until a subsequent healthy validation cycle.
                return StorageVolumeRecoveryResult.Recovering;
            }
            finally
            {
                Interlocked.Decrement(ref _activeRecoveries);
            }
        }

        /// <summary>Promotes Recovering → Healthy after a clean validation cycle.</summary>
        public bool TryPromoteHealthy(StorageVolumeId volumeId, DateTimeOffset utcNow)
        {
            var runtime = _registry.GetRequired(volumeId);
            if (runtime.State != StorageVolumeState.Recovering)
            {
                return false;
            }

            return _registry.Transition(volumeId, StorageVolumeState.Healthy, utcNow, "recovery-complete");
        }
    }

    /// <summary>Outcome of a recovery attempt.</summary>
    public enum StorageVolumeRecoveryResult
    {
        /// <summary>Volume was not in a recoverable state.</summary>
        NotEligible = 0,

        /// <summary>Recovery concurrency limit reached.</summary>
        Throttled = 1,

        /// <summary>Volume entered Recovering with gradual admission.</summary>
        Recovering = 2,

        /// <summary>Recovery validation failed.</summary>
        Failed = 3,
    }
}

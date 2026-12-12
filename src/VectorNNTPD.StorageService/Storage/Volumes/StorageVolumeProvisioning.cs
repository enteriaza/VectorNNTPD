namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>
    /// Explicit operator-driven replacement provisioning (no automatic format/adopt).
    /// </summary>
    public sealed class StorageVolumeProvisioning
    {
        /// <summary>Volume registry and inventory persistence.</summary>
        private readonly StorageVolumeRegistry _registry;
        /// <summary>Platform discovery for inspect/provision.</summary>
        private readonly IStorageDeviceDiscovery _discovery;
        /// <summary>Clock for provisioning timestamps.</summary>
        private readonly TimeProvider _time;

        /// <summary>Creates the provisioning service.</summary>
        public StorageVolumeProvisioning(
            StorageVolumeRegistry registry,
            IStorageDeviceDiscovery discovery,
            TimeProvider? timeProvider = null)
        {
            ArgumentNullException.ThrowIfNull(registry);
            ArgumentNullException.ThrowIfNull(discovery);
            _registry = registry;
            _discovery = discovery;
            _time = timeProvider ?? TimeProvider.System;
        }

        /// <summary>Inspects whatever device is currently at the configured path (read-only).</summary>
        public StorageDeviceObservation Inspect(StorageVolumeId volumeId)
        {
            var runtime = _registry.GetRequired(volumeId);
            return _discovery.Observe(runtime.ConfiguredPath, null, null, null);
        }

        /// <summary>
        /// Associates an approved physical/filesystem identity with <paramref name="volumeId"/>,
        /// bumps generation, writes manifest, and persists inventory.
        /// </summary>
        /// <remarks>
        /// Does not format disks. Caller must confirm durable identity strings match the intended device.
        /// </remarks>
        public StorageVolumeProvisionResult ProvisionReplacement(
            StorageVolumeId volumeId,
            string confirmedWwnOrSerial,
            string confirmedFilesystemUuid,
            bool writeManifest,
            bool confirmDestructiveIntent)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(confirmedWwnOrSerial);
            ArgumentException.ThrowIfNullOrWhiteSpace(confirmedFilesystemUuid);
            if (!confirmDestructiveIntent)
            {
                return StorageVolumeProvisionResult.ConfirmationRequired;
            }

            var runtime = _registry.GetRequired(volumeId);
            var utcNow = _time.GetUtcNow();
            if (runtime.State is not (StorageVolumeState.ReplacementPending or StorageVolumeState.Failed
                or StorageVolumeState.Missing or StorageVolumeState.Offline))
            {
                return StorageVolumeProvisionResult.InvalidState;
            }

            if (!_registry.Transition(volumeId, StorageVolumeState.Provisioning, utcNow, "provision-start")
                && runtime.State != StorageVolumeState.ReplacementPending)
            {
                // ReplacementPending → Provisioning is required; Failed/Missing may need ReplacementPending first.
                if (!_registry.Transition(volumeId, StorageVolumeState.ReplacementPending, utcNow, "provision-queue")
                    || !_registry.Transition(volumeId, StorageVolumeState.Provisioning, utcNow, "provision-start"))
                {
                    return StorageVolumeProvisionResult.InvalidState;
                }
            }

            var observation = _discovery.Observe(runtime.ConfiguredPath, null, null, null);
            if (!observation.Present || observation.Filesystem is not { Available: true })
            {
                runtime.ReportFailure(
                    StorageVolumeFailureKind.DeviceMissing,
                    observation.Detail ?? "device not present for provisioning",
                    StorageVolumeState.ReplacementPending,
                    utcNow,
                    transient: false);
                _registry.Gates.GetOrCreate(volumeId).SetState(runtime.State);
                return StorageVolumeProvisionResult.DeviceNotPresent;
            }

            var confirmed = confirmedWwnOrSerial.Trim().ToLowerInvariant();
            var physicalKey = observation.Physical.DurableKey;
            var fsUuid = observation.Filesystem.NormalizedUuid;
            if (physicalKey is not null
                && !string.Equals(physicalKey, confirmed, StringComparison.Ordinal)
                && !string.Equals(observation.Physical.Wwn, confirmed, StringComparison.OrdinalIgnoreCase)
                && !string.Equals(observation.Physical.SerialNumber, confirmed, StringComparison.OrdinalIgnoreCase))
            {
                runtime.ReportFailure(
                    StorageVolumeFailureKind.IdentityConflict,
                    "Confirmed physical identity does not match observed device.",
                    StorageVolumeState.ReplacementPending,
                    utcNow,
                    transient: false);
                _registry.Gates.GetOrCreate(volumeId).SetState(runtime.State);
                return StorageVolumeProvisionResult.IdentityMismatch;
            }

            if (observation.Physical.Availability == PhysicalIdentityAvailability.Unavailable
                && !string.Equals(fsUuid, confirmedFilesystemUuid.Trim(), StringComparison.OrdinalIgnoreCase))
            {
                // On platforms without WWN, confirmation must match filesystem UUID as well.
            }

            if (!string.Equals(fsUuid, confirmedFilesystemUuid.Trim(), StringComparison.OrdinalIgnoreCase))
            {
                runtime.ReportFailure(
                    StorageVolumeFailureKind.FilesystemIdentityMismatch,
                    "Confirmed filesystem UUID does not match observed filesystem.",
                    StorageVolumeState.ReplacementPending,
                    utcNow,
                    transient: false);
                _registry.Gates.GetOrCreate(volumeId).SetState(runtime.State);
                return StorageVolumeProvisionResult.IdentityMismatch;
            }

            var newGeneration = runtime.Generation + 1;
            runtime.BumpGeneration(newGeneration, runtime.ConfiguredPath);
            runtime.BindExpectedIdentities(
                observation.Physical.Wwn,
                observation.Physical.SerialNumber,
                fsUuid,
                observation.Filesystem.FilesystemType,
                observation.Physical.ControllerId);

            if (writeManifest)
            {
                StorageVolumeManifest.Write(
                    runtime.ConfiguredPath,
                    new StorageVolumeManifestDocument
                    {
                        Version = 1,
                        VolumeId = runtime.VolumeId.Value,
                        Generation = newGeneration,
                        Wwn = observation.Physical.Wwn,
                        Serial = observation.Physical.SerialNumber,
                        FilesystemUuid = fsUuid,
                        ProvisionedAtUtc = utcNow,
                    });
            }

            _registry.Transition(volumeId, StorageVolumeState.Validating, utcNow, "provision-validate");
            runtime.ClearTransientFailures(utcNow);
            _registry.Transition(volumeId, StorageVolumeState.Healthy, utcNow, "provision-complete");
            _registry.Persist();
            return StorageVolumeProvisionResult.Succeeded;
        }
    }

    /// <summary>Provisioning outcome.</summary>
    public enum StorageVolumeProvisionResult
    {
        /// <summary>Replacement activated with a new generation.</summary>
        Succeeded = 0,

        /// <summary>Caller must pass confirmDestructiveIntent=true.</summary>
        ConfirmationRequired = 1,

        /// <summary>Volume state does not allow provisioning.</summary>
        InvalidState = 2,

        /// <summary>No device present at the configured path.</summary>
        DeviceNotPresent = 3,

        /// <summary>Confirmed identity does not match the observed device.</summary>
        IdentityMismatch = 4,
    }
}

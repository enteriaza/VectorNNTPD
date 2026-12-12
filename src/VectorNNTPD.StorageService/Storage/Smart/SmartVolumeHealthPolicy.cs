using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>
    /// Maps SMART assessments to volume actions without conflating collection failures, environmental
    /// conditions, and confirmed media failures. SMART is an independent degradation reason.
    /// </summary>
    public sealed class SmartVolumeHealthPolicy
    {
        /// <summary>Volume registry to transition and latch.</summary>
        private readonly StorageVolumeRegistry _registry;
        /// <summary>SMART-to-volume policy options.</summary>
        private readonly StorageSmartOptions _options;

        /// <summary>Creates the policy bridge.</summary>
        public SmartVolumeHealthPolicy(
            StorageVolumeRegistry registry,
            IOptions<StorageSmartOptions> options)
        {
            ArgumentNullException.ThrowIfNull(registry);
            ArgumentNullException.ThrowIfNull(options);
            _registry = registry;
            _options = options.Value;
        }

        /// <summary>
        /// Applies a successful SMART snapshot to a correlated volume.
        /// Collection failures and Unavailable do not change volume state.
        /// </summary>
        /// <param name="volumeIdText">Correlated volume id captured at collection start.</param>
        /// <param name="generation">Volume generation captured at collection start.</param>
        /// <param name="snapshot">Successful health snapshot.</param>
        /// <param name="utcNow">Application clock.</param>
        /// <param name="collectionDurableKey">
        /// Physical durable key captured at collection start; rejects late results after replacement.
        /// </param>
        public bool TryApply(
            string? volumeIdText,
            int? generation,
            SmartHealthSnapshot snapshot,
            DateTimeOffset utcNow,
            string? collectionDurableKey = null)
        {
            ArgumentNullException.ThrowIfNull(snapshot);
            if (string.IsNullOrWhiteSpace(volumeIdText)
                || !StorageVolumeId.TryParse(volumeIdText, out var volumeId)
                || volumeId is null)
            {
                return false;
            }

            if (!_registry.TryGet(volumeId.Value, out var runtime) || runtime is null)
            {
                return false;
            }

            if (!SmartPhysicalIdentity.IsEpochStillValid(
                    runtime,
                    generation,
                    collectionDurableKey,
                    volumeIdText))
            {
                return false;
            }

            // Confirmed media/reliability Critical → Failed (latched; no auto SMART recovery).
            if (snapshot.MediaFailureConfirmed
                && snapshot.Health == SmartHealthState.Critical
                && _options.ApplyMediaCriticalToVolumeFailed
                && runtime.State is StorageVolumeState.Healthy
                    or StorageVolumeState.Degraded
                    or StorageVolumeState.Recovering
                    or StorageVolumeState.Suspect)
            {
                runtime.LatchSmartMediaFailure(utcNow, string.Join("; ", snapshot.Reasons));
                return _registry.Transition(
                    volumeId.Value,
                    StorageVolumeState.Failed,
                    utcNow,
                    "smart-media-critical");
            }

            // Environmental Critical or Warning → Degraded (recoverable).
            var environmentalAction =
                (snapshot.Health == SmartHealthState.Critical
                    && snapshot.ConditionCategory == SmartConditionCategory.Environmental
                    && _options.ApplyEnvironmentalCriticalToVolumeDegraded)
                || (snapshot.Health == SmartHealthState.Warning
                    && snapshot.EnvironmentalCondition
                    && _options.ApplyWarningToVolumeDegraded);

            if (environmentalAction
                && runtime.State is StorageVolumeState.Healthy or StorageVolumeState.Recovering)
            {
                runtime.SetSmartEnvironmentalDegradation(
                    utcNow,
                    string.Join("; ", snapshot.Reasons));
                return _registry.Transition(
                    volumeId.Value,
                    StorageVolumeState.Degraded,
                    utcNow,
                    "smart-environmental");
            }

            // Recovery: SMART healthy again — clear only SMART-derived environmental degradation.
            if (snapshot.Health == SmartHealthState.Healthy
                && _options.AllowSmartEnvironmentalRecovery
                && runtime.SmartDerivedDegradation
                && !runtime.SmartMediaFailureLatched)
            {
                return TryRecoverSmartEnvironmental(volumeId.Value, runtime, utcNow);
            }

            return false;
        }

        /// <summary>Clears SMART environmental degradation after a Healthy observation.</summary>
        /// <param name="volumeId">Volume to transition.</param>
        /// <param name="runtime">Current volume runtime.</param>
        /// <param name="utcNow">Transition timestamp.</param>
        /// <returns><see langword="true"/> when recovery was applied.</returns>
        private bool TryRecoverSmartEnvironmental(
            StorageVolumeId volumeId,
            StorageVolumeRuntime runtime,
            DateTimeOffset utcNow)
        {
            // Never clear unrelated subsystem failures.
            if (runtime.FailureKind is not StorageVolumeFailureKind.None
                and not StorageVolumeFailureKind.SmartEnvironmental)
            {
                runtime.ClearSmartEnvironmentalFlagOnly();
                return false;
            }

            if (runtime.State != StorageVolumeState.Degraded)
            {
                runtime.ClearSmartEnvironmentalFlagOnly();
                return false;
            }

            runtime.ClearSmartEnvironmentalDegradation(utcNow);
            return _registry.Transition(
                volumeId,
                StorageVolumeState.Healthy,
                utcNow,
                "smart-environmental-recovered");
        }
    }
}

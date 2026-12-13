using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Outcome of evaluating whether a JBOD destination may accept new migration writes.
    /// Uses existing volume-health and SMART classifications only.
    /// </summary>
    /// <param name="Eligible">True when new migration writes are permitted.</param>
    /// <param name="Reason">Stable machine-oriented reason code.</param>
    /// <param name="Detail">Human-readable detail (no secrets).</param>
    /// <param name="VolumeState">Registry volume state when known.</param>
    /// <param name="SmartHealth">Latest successful SMART health when known.</param>
    /// <param name="SmartFresh">True when a non-stale successful SMART observation was used.</param>
    /// <param name="VolumeValidatedUtc">Last volume validation timestamp when known.</param>
    /// <param name="SmartObservedUtc">SMART observation timestamp when known.</param>
    public readonly record struct JbodMigrationDestinationHealthVerdict(
        bool Eligible,
        string Reason,
        string Detail,
        StorageVolumeState? VolumeState,
        SmartHealthState? SmartHealth,
        bool SmartFresh,
        DateTimeOffset? VolumeValidatedUtc,
        DateTimeOffset? SmartObservedUtc);

    /// <summary>
    /// Evaluates JBOD destination write eligibility for cold-segment migration using
    /// startup-bound physical identity, <see cref="IStorageVolumeRegistry"/>, and
    /// <see cref="ISmartObservationStore"/>.
    /// </summary>
    public interface IJbodMigrationDestinationHealth
    {
        /// <summary>
        /// Evaluates whether <paramref name="volumeId"/> / <paramref name="jbodPath"/> may accept
        /// new migration writes right now.
        /// </summary>
        /// <param name="volumeId">Logical JBOD volume id.</param>
        /// <param name="jbodPath">Configured JBOD path.</param>
        /// <param name="boundPhysicalKey">
        /// Startup-bound <see cref="JbodPhysicalDiskIdentity.Key"/> for this destination.
        /// </param>
        JbodMigrationDestinationHealthVerdict Evaluate(
            string volumeId,
            string jbodPath,
            string boundPhysicalKey);
    }

    /// <summary>
    /// Default health gate: path must still resolve to the startup-bound physical disk, the volume
    /// registry must associate that same durable physical identity, and a fresh SMART Healthy
    /// observation must belong to that disk. Recovering volumes are excluded from migration writes.
    /// </summary>
    public sealed class JbodMigrationDestinationHealth : IJbodMigrationDestinationHealth
    {
        /// <summary>Volume registry for Healthy/Failed state and durable physical keys.</summary>
        private readonly IStorageVolumeRegistry _volumes;
        /// <summary>SMART observation history correlated by durable physical identity.</summary>
        private readonly ISmartObservationStore _smartHistory;
        /// <summary>Resolves OS-level physical disk identity for a JBOD path.</summary>
        private readonly IJbodPhysicalDiskIdentityResolver _diskIdentity;
        /// <summary>Spool options containing configured JBOD destinations.</summary>
        private readonly IOptions<StorageSpoolOptions> _spool;
        /// <summary>SMART policy options for warning/critical degradation.</summary>
        private readonly IOptions<StorageSmartOptions> _smart;
        /// <summary>Clock for observation freshness checks.</summary>
        private readonly TimeProvider _time;

        /// <summary>Creates the evaluator.</summary>
        public JbodMigrationDestinationHealth(
            IStorageVolumeRegistry volumes,
            ISmartObservationStore smartHistory,
            IJbodPhysicalDiskIdentityResolver diskIdentity,
            IOptions<StorageSpoolOptions> spool,
            IOptions<StorageSmartOptions> smart,
            TimeProvider? timeProvider = null)
        {
            ArgumentNullException.ThrowIfNull(volumes);
            ArgumentNullException.ThrowIfNull(smartHistory);
            ArgumentNullException.ThrowIfNull(diskIdentity);
            ArgumentNullException.ThrowIfNull(spool);
            ArgumentNullException.ThrowIfNull(smart);
            _volumes = volumes;
            _smartHistory = smartHistory;
            _diskIdentity = diskIdentity;
            _spool = spool;
            _smart = smart;
            _time = timeProvider ?? TimeProvider.System;
        }

        /// <inheritdoc />
        public JbodMigrationDestinationHealthVerdict Evaluate(
            string volumeId,
            string jbodPath,
            string boundPhysicalKey)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(volumeId);
            ArgumentException.ThrowIfNullOrWhiteSpace(jbodPath);
            ArgumentException.ThrowIfNullOrWhiteSpace(boundPhysicalKey);

            if (!StorageVolumeId.TryParse(volumeId, out var parsed) || parsed is null)
            {
                return Ineligible(
                    "volume-id-invalid",
                    "VolumeId '" + volumeId + "' is not a valid jbod-NNNN id.",
                    volumeState: null,
                    smart: null,
                    smartFresh: false,
                    validated: null,
                    smartAt: null);
            }

            JbodPhysicalDiskIdentity liveIdentity;
            try
            {
                liveIdentity = _diskIdentity.ResolveRequired(jbodPath);
            }
            catch (Exception ex)
            {
                return Ineligible(
                    "physical-identity-unresolved",
                    "Cannot resolve physical disk for path '" + jbodPath + "': " + ex.Message,
                    volumeState: null,
                    smart: null,
                    smartFresh: false,
                    validated: null,
                    smartAt: null);
            }

            if (!string.Equals(liveIdentity.Key, boundPhysicalKey, StringComparison.Ordinal))
            {
                return Ineligible(
                    "physical-identity-changed",
                    "Bound physical key '"
                    + boundPhysicalKey
                    + "' does not match live resolution '"
                    + liveIdentity.Key
                    + "'.",
                    volumeState: null,
                    smart: null,
                    smartFresh: false,
                    validated: null,
                    smartAt: null);
            }

            var comparable = liveIdentity.ComparableDurableKey
                ?? JbodMigrationPhysicalIdentityAssociation.TryDeriveComparableDurableKey(liveIdentity.Key);
            if (string.IsNullOrWhiteSpace(comparable))
            {
                return Ineligible(
                    "physical-identity-not-associable",
                    "Physical key '"
                    + liveIdentity.Key
                    + "' has no durable WWN/serial counterpart for SMART association.",
                    volumeState: null,
                    smart: SmartHealthState.Unknown,
                    smartFresh: false,
                    validated: null,
                    smartAt: null);
            }

            if (!_volumes.TryGet(parsed.Value, out var runtime) || runtime is null)
            {
                return Ineligible(
                    "volume-not-registered",
                    "Volume '" + volumeId + "' is not present in the volume registry.",
                    volumeState: null,
                    smart: null,
                    smartFresh: false,
                    validated: null,
                    smartAt: null);
            }

            var state = runtime.State;
            var validated = runtime.LastValidatedUtc;
            var configured = Path.GetFullPath(runtime.ConfiguredPath.Trim());
            var expected = Path.GetFullPath(jbodPath.Trim());
            if (!string.Equals(configured, expected, StringComparison.OrdinalIgnoreCase))
            {
                return Ineligible(
                    "path-mismatch",
                    "Configured path '" + expected + "' does not match registry path '" + configured + "'.",
                    state,
                    smart: null,
                    smartFresh: false,
                    validated,
                    smartAt: null);
            }

            if (!runtime.Physical.HasDurableKey || string.IsNullOrWhiteSpace(runtime.Physical.DurableKey))
            {
                return Ineligible(
                    "volume-physical-identity-missing",
                    "Volume '"
                    + volumeId
                    + "' has no durable physical-disk association in the registry.",
                    state,
                    smart: SmartHealthState.Unknown,
                    smartFresh: false,
                    validated,
                    smartAt: null);
            }

            if (!JbodMigrationPhysicalIdentityAssociation.MatchesVolumePhysical(comparable, runtime.Physical))
            {
                return Ineligible(
                    "volume-physical-mismatch",
                    "Volume durable key '"
                    + runtime.Physical.DurableKey
                    + "' does not match migration disk '"
                    + comparable
                    + "'.",
                    state,
                    smart: SmartHealthState.Unknown,
                    smartFresh: false,
                    validated,
                    smartAt: null);
            }

            if (runtime.SmartMediaFailureLatched
                || runtime.FailureKind == StorageVolumeFailureKind.SmartMediaFailure)
            {
                return Ineligible(
                    "smart-media-failure",
                    "SMART media/reliability failure is latched for volume '" + volumeId + "'.",
                    state,
                    smart: SmartHealthState.Critical,
                    smartFresh: false,
                    validated,
                    smartAt: null);
            }

            if (state != StorageVolumeState.Healthy)
            {
                return Ineligible(
                    "volume-not-healthy",
                    "Volume state is " + state.ToString()
                    + " (failureKind=" + runtime.FailureKind.ToString() + "); migration writes require Healthy.",
                    state,
                    smart: null,
                    smartFresh: false,
                    validated,
                    smartAt: null);
            }

            var monitorInterval = _spool.Value.MonitorInterval;
            if (monitorInterval <= TimeSpan.Zero)
            {
                monitorInterval = StorageSpoolOptions.DefaultMonitorInterval;
            }

            var volumeFreshnessLimit = TimeSpan.FromTicks(monitorInterval.Ticks * 3);
            var now = _time.GetUtcNow();
            if (validated == default
                || now - validated > volumeFreshnessLimit)
            {
                return Ineligible(
                    "volume-validation-stale",
                    "Last volume validation at "
                    + validated.ToString("o")
                    + " is missing or older than "
                    + volumeFreshnessLimit.ToString()
                    + ".",
                    state,
                    smart: null,
                    smartFresh: false,
                    validated == default ? null : validated,
                    smartAt: null);
            }

            var smartOptions = _smart.Value;
            if (!smartOptions.Enabled)
            {
                return Ineligible(
                    "smart-monitoring-disabled",
                    "StorageServer:MetadataDb:Enabled is false; migration refuses to treat SMART as healthy.",
                    state,
                    smart: SmartHealthState.Unavailable,
                    smartFresh: false,
                    validated,
                    smartAt: null);
            }

            var observation = _smartHistory.GetLatestSuccessful(
                comparable,
                volumeId,
                runtime.Generation);
            if (observation is null)
            {
                // Same durable key only — still verify it is not bound to another volume.
                var byKey = _smartHistory.GetLatestSuccessful(comparable);
                if (byKey is null)
                {
                    return Ineligible(
                        "smart-observation-missing",
                        "No successful SMART observation for device '" + comparable + "'.",
                        state,
                        smart: SmartHealthState.Unknown,
                        smartFresh: false,
                        validated,
                        smartAt: null);
                }

                observation = byKey;
            }

            if (!JbodMigrationPhysicalIdentityAssociation.MatchesSmartObservation(
                    comparable,
                    volumeId,
                    runtime.Generation,
                    observation,
                    out var identityReject))
            {
                return Ineligible(
                    identityReject ?? "smart-observation-disk-mismatch",
                    "SMART observation for '"
                    + comparable
                    + "' failed identity association ("
                    + (identityReject ?? "mismatch")
                    + ").",
                    state,
                    observation.Health,
                    smartFresh: false,
                    validated,
                    observation.AtUtc);
            }

            if (observation.Stale)
            {
                return Ineligible(
                    "smart-observation-stale",
                    "Latest SMART observation for '" + comparable + "' is marked stale.",
                    state,
                    observation.Health,
                    smartFresh: false,
                    validated,
                    observation.AtUtc);
            }

            var smartInterval = smartOptions.MonitoringInterval;
            if (smartInterval <= TimeSpan.Zero)
            {
                smartInterval = StorageSmartOptions.DefaultMonitoringInterval;
            }

            var smartFreshnessLimit = TimeSpan.FromTicks(smartInterval.Ticks * 2);
            if (now - observation.AtUtc > smartFreshnessLimit)
            {
                return Ineligible(
                    "smart-observation-stale",
                    "Latest SMART observation at "
                    + observation.AtUtc.ToString("o")
                    + " is older than "
                    + smartFreshnessLimit.ToString()
                    + ".",
                    state,
                    observation.Health,
                    smartFresh: false,
                    validated,
                    observation.AtUtc);
            }

            if (observation.Health is null
                || observation.Health is SmartHealthState.Unknown or SmartHealthState.Unavailable)
            {
                return Ineligible(
                    "smart-health-unknown",
                    "SMART health is "
                    + (observation.Health?.ToString() ?? "null")
                    + " for '"
                    + comparable
                    + "'.",
                    state,
                    observation.Health,
                    smartFresh: true,
                    validated,
                    observation.AtUtc);
            }

            if (observation.Health is SmartHealthState.Warning or SmartHealthState.Critical)
            {
                return Ineligible(
                    observation.Health == SmartHealthState.Critical
                        ? "smart-health-critical"
                        : "smart-health-warning",
                    "SMART health is "
                    + observation.Health.ToString()
                    + " (category="
                    + (observation.ConditionCategory?.ToString() ?? "none")
                    + ").",
                    state,
                    observation.Health,
                    smartFresh: true,
                    validated,
                    observation.AtUtc);
            }

            if (observation.Health != SmartHealthState.Healthy)
            {
                return Ineligible(
                    "smart-health-not-healthy",
                    "SMART health is " + observation.Health.ToString() + ".",
                    state,
                    observation.Health,
                    smartFresh: true,
                    validated,
                    observation.AtUtc);
            }

            return new JbodMigrationDestinationHealthVerdict(
                Eligible: true,
                Reason: "eligible",
                Detail: "Bound disk '"
                    + boundPhysicalKey
                    + "' / durable '"
                    + comparable
                    + "' matches volume and fresh SMART Healthy observation.",
                VolumeState: state,
                SmartHealth: SmartHealthState.Healthy,
                SmartFresh: true,
                VolumeValidatedUtc: validated,
                SmartObservedUtc: observation.AtUtc);
        }

        /// <summary>Factory for an ineligible verdict with the given reason/detail.</summary>
        private static JbodMigrationDestinationHealthVerdict Ineligible(
            string reason,
            string detail,
            StorageVolumeState? volumeState,
            SmartHealthState? smart,
            bool smartFresh,
            DateTimeOffset? validated,
            DateTimeOffset? smartAt) =>
            new(
                Eligible: false,
                Reason: reason,
                Detail: detail,
                VolumeState: volumeState,
                SmartHealth: smart,
                SmartFresh: smartFresh,
                VolumeValidatedUtc: validated,
                SmartObservedUtc: smartAt);
    }
}

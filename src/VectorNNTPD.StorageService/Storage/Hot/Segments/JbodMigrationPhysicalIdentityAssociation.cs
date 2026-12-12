using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Explicit physical-disk association checks for migration health gating.
    /// Compares migration-bound keys, volume registry physical identity, and SMART observations
    /// in the shared durable-key namespace — never mount paths or drive letters.
    /// </summary>
    public static class JbodMigrationPhysicalIdentityAssociation
    {
        /// <summary>
        /// Derives the SMART/volume durable key counterpart for a migration identity key when the
        /// format is known. Returns null for enumeration-only or unrecognized keys.
        /// </summary>
        public static string? TryDeriveComparableDurableKey(string migrationPhysicalKey)
        {
            if (string.IsNullOrWhiteSpace(migrationPhysicalKey))
            {
                return null;
            }

            var key = migrationPhysicalKey.Trim();
            if (key.StartsWith("linux-wwid:", StringComparison.OrdinalIgnoreCase))
            {
                var wwn = key["linux-wwid:".Length..].Trim().ToLowerInvariant();
                return string.IsNullOrWhiteSpace(wwn) ? null : wwn;
            }

            if (key.StartsWith("linux-serial:", StringComparison.OrdinalIgnoreCase))
            {
                var serial = key["linux-serial:".Length..].Trim().ToLowerInvariant();
                return string.IsNullOrWhiteSpace(serial) ? null : "serial:" + serial;
            }

            // win-disk: and linux-disk: are enumeration/sysfs names — not SMART durable keys.
            return null;
        }

        /// <summary>
        /// Returns whether <paramref name="comparableDurableKey"/> matches the volume's physical
        /// durable identity.
        /// </summary>
        public static bool MatchesVolumePhysical(
            string comparableDurableKey,
            PhysicalDeviceIdentity physical)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(comparableDurableKey);
            ArgumentNullException.ThrowIfNull(physical);
            if (!physical.HasDurableKey || string.IsNullOrWhiteSpace(physical.DurableKey))
            {
                return false;
            }

            return string.Equals(physical.DurableKey, comparableDurableKey, StringComparison.Ordinal);
        }

        /// <summary>
        /// Returns whether a SMART observation belongs to the expected physical disk / volume.
        /// Rejects ambiguous or ephemeral history keys and observations bound to another volume.
        /// </summary>
        public static bool MatchesSmartObservation(
            string comparableDurableKey,
            string volumeId,
            int generation,
            SmartObservation observation,
            out string? rejectReason)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(comparableDurableKey);
            ArgumentException.ThrowIfNullOrWhiteSpace(volumeId);
            ArgumentNullException.ThrowIfNull(observation);

            var deviceKey = observation.DeviceKey ?? string.Empty;
            if (deviceKey.StartsWith("ambiguous:", StringComparison.OrdinalIgnoreCase)
                || deviceKey.StartsWith("ephemeral:", StringComparison.OrdinalIgnoreCase))
            {
                rejectReason = "smart-identity-ambiguous";
                return false;
            }

            var observationDurable = observation.DurableKey;
            if (string.IsNullOrWhiteSpace(observationDurable))
            {
                // History keyed by durable key alone (DeviceKey == durable).
                observationDurable = deviceKey;
            }

            if (string.IsNullOrWhiteSpace(observationDurable)
                || !string.Equals(observationDurable, comparableDurableKey, StringComparison.Ordinal))
            {
                rejectReason = "smart-observation-disk-mismatch";
                return false;
            }

            if (!string.IsNullOrWhiteSpace(observation.VolumeId)
                && !string.Equals(observation.VolumeId, volumeId, StringComparison.OrdinalIgnoreCase))
            {
                rejectReason = "smart-observation-volume-mismatch";
                return false;
            }

            if (observation.Generation is { } gen
                && !string.IsNullOrWhiteSpace(observation.VolumeId)
                && gen != generation)
            {
                rejectReason = "smart-observation-generation-mismatch";
                return false;
            }

            rejectReason = null;
            return true;
        }
    }
}

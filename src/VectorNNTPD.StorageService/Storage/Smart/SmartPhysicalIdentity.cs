using System.Security.Cryptography;
using System.Text;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>
    /// Physical SMART identity confidence and history-key isolation.
    /// Device paths are locators only; model numbers are never unique identity.
    /// </summary>
    public static class SmartPhysicalIdentity
    {
        /// <summary>Observation schema version for persisted history.</summary>
        public const int ObservationSchemaVersion = 2;

        /// <summary>Classifies confidence from a volume physical identity.</summary>
        public static SmartIdentityConfidence Classify(PhysicalDeviceIdentity physical)
        {
            ArgumentNullException.ThrowIfNull(physical);
            if (physical.Availability != PhysicalIdentityAvailability.Available
                || physical.DurableKey is null)
            {
                return SmartIdentityConfidence.Unavailable;
            }

            if (!string.IsNullOrWhiteSpace(physical.Wwn))
            {
                return SmartIdentityConfidence.Strong;
            }

            // Serial-only: strong when reasonably distinctive; otherwise partial.
            var serial = physical.SerialNumber?.Trim() ?? string.Empty;
            return serial.Length >= 6
                ? SmartIdentityConfidence.Strong
                : SmartIdentityConfidence.Partial;
        }

        /// <summary>Classifies confidence from a SMART identity record.</summary>
        public static SmartIdentityConfidence Classify(SmartDeviceIdentity identity)
        {
            ArgumentNullException.ThrowIfNull(identity);
            if (identity.Confidence is SmartIdentityConfidence.Ambiguous)
            {
                return SmartIdentityConfidence.Ambiguous;
            }

            if (string.IsNullOrWhiteSpace(identity.DurableKey))
            {
                return SmartIdentityConfidence.Unavailable;
            }

            if (!string.IsNullOrWhiteSpace(identity.Wwn))
            {
                return SmartIdentityConfidence.Strong;
            }

            var serial = identity.SerialNumber?.Trim() ?? string.Empty;
            return serial.Length >= 6
                ? SmartIdentityConfidence.Strong
                : SmartIdentityConfidence.Partial;
        }

        /// <summary>
        /// Resolves the history key for persistence. Ambiguous/unavailable identities never share
        /// a durable key with another device; volume+generation scopes ephemeral lineages.
        /// </summary>
        public static string ResolveHistoryKey(
            SmartDeviceIdentity identity,
            string? volumeId,
            int? generation)
        {
            ArgumentNullException.ThrowIfNull(identity);
            var confidence = Classify(identity);
            return confidence switch
            {
                SmartIdentityConfidence.Strong or SmartIdentityConfidence.Partial
                    when !string.IsNullOrWhiteSpace(identity.DurableKey)
                    => identity.DurableKey!,

                SmartIdentityConfidence.Ambiguous
                    when !string.IsNullOrWhiteSpace(identity.DurableKey)
                    => "ambiguous:" + identity.DurableKey + ":" + PathFingerprint(identity.DevicePath),

                _ when !string.IsNullOrWhiteSpace(volumeId) && generation is { } gen
                    => $"ephemeral:vol:{volumeId}:g{gen}:{PathFingerprint(identity.DevicePath)}",

                _ => "ephemeral:path:" + PathFingerprint(identity.DevicePath),
            };
        }

        /// <summary>
        /// Marks simultaneous devices that share the same durable key as Ambiguous so histories
        /// do not merge by “last discovered wins”.
        /// </summary>
        public static IReadOnlyList<SmartDevice> IsolateDuplicateIdentities(IReadOnlyList<SmartDevice> devices)
        {
            ArgumentNullException.ThrowIfNull(devices);
            if (devices.Count <= 1)
            {
                return devices;
            }

            var counts = new Dictionary<string, int>(StringComparer.Ordinal);
            using var loopEnumerator12 = (devices).GetEnumerator();
            while (loopEnumerator12.MoveNext())
            {
                var device = loopEnumerator12.Current;
                var key = device.Identity.DurableKey;
                if (string.IsNullOrWhiteSpace(key))
                {
                    continue;
                }

                counts[key] = counts.TryGetValue(key, out var n) ? n + 1 : 1;
            }

            if (counts.Values.All(static c => c <= 1))
            {
                return devices;
            }

            var result = new List<SmartDevice>(devices.Count);
            foreach (var device in devices)
            {
                var key = device.Identity.DurableKey;
                if (!string.IsNullOrWhiteSpace(key) && counts.TryGetValue(key, out var n) && n > 1)
                {
                    var identity = device.Identity with { Confidence = SmartIdentityConfidence.Ambiguous };
                    result.Add(device with { Identity = identity });
                }
                else
                {
                    var confidence = Classify(device.Identity);
                    result.Add(device.Identity.Confidence == confidence
                        ? device
                        : device with { Identity = device.Identity with { Confidence = confidence } });
                }
            }

            return result;
        }

        /// <summary>
        /// Whether a completed collection epoch may still be applied to the live volume/device.
        /// </summary>
        public static bool IsEpochStillValid(
            StorageVolumeRuntime? runtime,
            int? collectedGeneration,
            string? collectedDurableKey,
            string? collectedVolumeId)
        {
            if (string.IsNullOrWhiteSpace(collectedVolumeId))
            {
                // Uncorrelated device: no volume policy apply; history key isolation still applies.
                return true;
            }

            if (runtime is null)
            {
                return false;
            }

            if (!string.Equals(runtime.VolumeId.Value, collectedVolumeId, StringComparison.Ordinal))
            {
                return false;
            }

            if (collectedGeneration is { } gen && runtime.Generation != gen)
            {
                return false;
            }

            // Replacement disk with a new durable key must not inherit predecessor results.
            if (!string.IsNullOrWhiteSpace(collectedDurableKey)
                && runtime.Physical.DurableKey is { } liveKey
                && !string.Equals(liveKey, collectedDurableKey, StringComparison.Ordinal))
            {
                return false;
            }

            return true;
        }

        /// <summary>Builds a non-permanent path fingerprint for Unavailable identity isolation.</summary>
        /// <param name="devicePath">OS device path.</param>
        /// <returns>Fingerprint text.</returns>
        private static string PathFingerprint(string? devicePath)
        {
            var path = string.IsNullOrWhiteSpace(devicePath) ? "unknown" : devicePath.Trim();
            var hash = SHA256.HashData(Encoding.UTF8.GetBytes(path));
            return Convert.ToHexString(hash.AsSpan(0, 8));
        }
    }
}

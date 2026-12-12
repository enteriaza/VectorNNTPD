namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>Whether a platform could supply a durable physical disk identity.</summary>
    public enum PhysicalIdentityAvailability
    {
        /// <summary>WWN and/or serial were obtained from the OS.</summary>
        Available = 0,

        /// <summary>Platform cannot expose a reliable physical identity (reported, not invented).</summary>
        Unavailable = 1,

        /// <summary>Discovery has not completed for this path.</summary>
        Unknown = 2,
    }

    /// <summary>
    /// Stable physical disk identity where the OS exposes it.
    /// </summary>
    /// <remarks>
    /// Prefer WWN over serial. Never use <c>/dev/sdX</c> or ephemeral enumeration names as
    /// permanent identity. When <see cref="Availability"/> is
    /// <see cref="PhysicalIdentityAvailability.Unavailable"/>, callers must apply a conservative
    /// policy rather than substituting a device path.
    /// </remarks>
    /// <param name="Availability">Whether durable physical identity fields are present.</param>
    /// <param name="Wwn">World Wide Name when known (normalized lowercase).</param>
    /// <param name="SerialNumber">Device serial when known.</param>
    /// <param name="Model">Device model string when known.</param>
    /// <param name="DevicePath">Current OS device path (informational; not permanent identity).</param>
    /// <param name="ControllerId">Parent HBA/controller identity when known.</param>
    public sealed record PhysicalDeviceIdentity(
        PhysicalIdentityAvailability Availability,
        string? Wwn,
        string? SerialNumber,
        string? Model,
        string? DevicePath,
        string? ControllerId)
    {
        /// <summary>Empty unknown identity.</summary>
        public static PhysicalDeviceIdentity Unknown { get; } =
            new(PhysicalIdentityAvailability.Unknown, null, null, null, null, null);

        /// <summary>Platform reported that durable physical identity is not available.</summary>
        public static PhysicalDeviceIdentity PlatformUnavailable(string? devicePath = null, string? controllerId = null) =>
            new(PhysicalIdentityAvailability.Unavailable, null, null, null, devicePath, controllerId);

        /// <summary>Returns whether this identity can match an expected inventory binding.</summary>
        public bool HasDurableKey =>
            Availability == PhysicalIdentityAvailability.Available
            && (!string.IsNullOrWhiteSpace(Wwn) || !string.IsNullOrWhiteSpace(SerialNumber));

        /// <summary>Normalized durable key (WWN preferred, else serial).</summary>
        public string? DurableKey
        {
            get
            {
                if (!string.IsNullOrWhiteSpace(Wwn))
                {
                    return Normalize(Wwn);
                }

                if (!string.IsNullOrWhiteSpace(SerialNumber))
                {
                    return "serial:" + Normalize(SerialNumber);
                }

                return null;
            }
        }

        /// <summary>Compares durable keys (WWN/serial), ignoring ephemeral device paths.</summary>
        public bool MatchesExpected(string? expectedWwn, string? expectedSerial)
        {
            if (Availability != PhysicalIdentityAvailability.Available)
            {
                return false;
            }

            if (!string.IsNullOrWhiteSpace(expectedWwn))
            {
                return string.Equals(Normalize(Wwn), Normalize(expectedWwn), StringComparison.Ordinal);
            }

            if (!string.IsNullOrWhiteSpace(expectedSerial))
            {
                return string.Equals(Normalize(SerialNumber), Normalize(expectedSerial), StringComparison.Ordinal);
            }

            return false;
        }

        /// <summary>Trims and lowercases identity strings; empty becomes null.</summary>
        /// <param name="value">Raw identity text.</param>
        /// <returns>Normalized text, or null when blank.</returns>
        private static string? Normalize(string? value) =>
            string.IsNullOrWhiteSpace(value) ? null : value.Trim().ToLowerInvariant();
    }
}

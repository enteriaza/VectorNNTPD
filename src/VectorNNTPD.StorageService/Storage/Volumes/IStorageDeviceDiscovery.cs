namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>One discovered device/filesystem observation for a configured path.</summary>
    /// <param name="ConfiguredPath">Configured mount path that was inspected.</param>
    /// <param name="Present">Whether any device/filesystem was observed.</param>
    /// <param name="Physical">Physical identity (may be Unavailable on some platforms).</param>
    /// <param name="Filesystem">Filesystem identity when measurable.</param>
    /// <param name="UnexpectedDevice">True when a durable identity conflicts with inventory expectations.</param>
    /// <param name="Detail">Non-secret diagnostic detail.</param>
    public sealed record StorageDeviceObservation(
        string ConfiguredPath,
        bool Present,
        PhysicalDeviceIdentity Physical,
        FilesystemIdentity? Filesystem,
        bool UnexpectedDevice,
        string? Detail);

    /// <summary>Platform-specific device and filesystem discovery.</summary>
    public interface IStorageDeviceDiscovery
    {
        /// <summary>Platform name for logs (<c>linux</c>, <c>windows</c>, <c>test</c>).</summary>
        string PlatformName { get; }

        /// <summary>Whether durable physical disk identity (WWN/serial) is supported.</summary>
        bool SupportsPhysicalIdentity { get; }

        /// <summary>Observes the device/filesystem currently backing <paramref name="configuredPath"/>.</summary>
        StorageDeviceObservation Observe(
            string configuredPath,
            string? expectedWwn,
            string? expectedSerial,
            string? expectedFilesystemUuid);
    }

    /// <summary>Mount-point and fallthrough validation.</summary>
    public interface IStorageMountInspector
    {
        /// <summary>
        /// Verifies that <paramref name="configuredPath"/> is a distinct mount/volume root
        /// and optionally matches <paramref name="expectedFilesystemUuid"/>.
        /// </summary>
        StorageMountInspectionResult Inspect(string configuredPath, string? expectedFilesystemUuid);
    }

    /// <summary>Result of mount inspection.</summary>
    /// <param name="IsMountPoint">Path is a verified mount/volume root.</param>
    /// <param name="FilesystemUuid">Observed filesystem UUID when known.</param>
    /// <param name="FilesystemType">Observed filesystem type when known.</param>
    /// <param name="Error">Failure reason when validation fails.</param>
    public readonly record struct StorageMountInspectionResult(
        bool IsMountPoint,
        string? FilesystemUuid,
        string? FilesystemType,
        string? Error);
}

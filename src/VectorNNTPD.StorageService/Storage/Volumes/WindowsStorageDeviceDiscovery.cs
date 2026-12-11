using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Text;

namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>
    /// Windows development discovery using volume roots and <c>GetVolumeInformation</c>.
    /// </summary>
    /// <remarks>
    /// Physical identity uses <see cref="WindowsPhysicalDiskIdentityProbe"/> (device number +
    /// hardware serial from <c>\\.\PhysicalDriveN</c>). Volume serial numbers remain filesystem
    /// identity only. Nested non-root paths are not treated as safe mount points (fallthrough risk).
    /// Multipath/virtual disks without a hardware serial remain
    /// <see cref="PhysicalIdentityAvailability.Unavailable"/>.
    /// </remarks>
    [SupportedOSPlatform("windows")]
    public sealed class WindowsStorageDeviceDiscovery : IStorageDeviceDiscovery
    {
        private readonly IFileSystemCapacityProbe _capacityProbe;

        /// <summary>Creates Windows discovery.</summary>
        public WindowsStorageDeviceDiscovery(IFileSystemCapacityProbe capacityProbe)
        {
            ArgumentNullException.ThrowIfNull(capacityProbe);
            _capacityProbe = capacityProbe;
        }

        /// <inheritdoc />
        public string PlatformName => "windows";

        /// <inheritdoc />
        public bool SupportsPhysicalIdentity => true;

        /// <inheritdoc />
        public StorageDeviceObservation Observe(
            string configuredPath,
            string? expectedWwn,
            string? expectedSerial,
            string? expectedFilesystemUuid)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(configuredPath);
            var path = configuredPath.Trim();
            var mount = WindowsStorageMountInspector.InspectPath(path, expectedFilesystemUuid);
            var capacity = _capacityProbe.Probe(path);
            if (!mount.IsMountPoint)
            {
                return new StorageDeviceObservation(
                    path,
                    Present: Directory.Exists(path) || capacity.Available,
                    PhysicalDeviceIdentity.PlatformUnavailable(devicePath: path),
                    Filesystem: null,
                    UnexpectedDevice: false,
                    Detail: mount.Error ?? "Path is not a verified volume root.");
            }

            if (!capacity.Available)
            {
                return new StorageDeviceObservation(
                    path,
                    Present: false,
                    PhysicalDeviceIdentity.PlatformUnavailable(devicePath: path),
                    Filesystem: new FilesystemIdentity(
                        mount.FilesystemUuid,
                        mount.FilesystemType,
                        path,
                        IsMountPoint: true,
                        0,
                        0,
                        0,
                        Available: false,
                        capacity.Error),
                    UnexpectedDevice: false,
                    Detail: capacity.Error);
            }

            var fs = new FilesystemIdentity(
                mount.FilesystemUuid,
                mount.FilesystemType,
                path,
                IsMountPoint: true,
                capacity.TotalBytes,
                capacity.UsedBytes,
                capacity.AvailableBytes,
                Available: true,
                Error: null);

            var full = Path.GetFullPath(path);
            PhysicalDeviceIdentity physical;
            if (WindowsPhysicalDiskIdentityProbe.TryResolveFromVolumePath(full, out var probe, out _))
            {
                physical = WindowsPhysicalDiskIdentityProbe.ToPhysicalIdentity(in probe);
            }
            else
            {
                physical = PhysicalDeviceIdentity.PlatformUnavailable(devicePath: path);
            }

            var unexpected = false;
            var detail = (string?)null;
            if (!string.IsNullOrWhiteSpace(expectedFilesystemUuid)
                && !string.Equals(
                    fs.NormalizedUuid,
                    expectedFilesystemUuid.Trim().ToLowerInvariant(),
                    StringComparison.Ordinal))
            {
                unexpected = true;
                detail = "Filesystem UUID does not match inventory.";
            }

            if (physical.HasDurableKey
                && (expectedWwn is not null || expectedSerial is not null)
                && !physical.MatchesExpected(expectedWwn, expectedSerial))
            {
                unexpected = true;
                detail = "Physical identity does not match inventory.";
            }

            return new StorageDeviceObservation(
                path,
                Present: true,
                physical,
                fs,
                unexpected,
                detail);
        }
    }

    /// <summary>Windows mount/volume-root inspector.</summary>
    [SupportedOSPlatform("windows")]
    public sealed class WindowsStorageMountInspector : IStorageMountInspector
    {
        /// <inheritdoc />
        public StorageMountInspectionResult Inspect(string configuredPath, string? expectedFilesystemUuid) =>
            InspectPath(configuredPath, expectedFilesystemUuid);

        /// <summary>Shared path inspection used by discovery.</summary>
        internal static StorageMountInspectionResult InspectPath(string configuredPath, string? expectedFilesystemUuid)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(configuredPath);
            var path = configuredPath.Trim();
            string full;
            try
            {
                full = Path.GetFullPath(path);
            }
            catch (Exception ex)
            {
                return new StorageMountInspectionResult(false, null, null, ex.GetType().Name + ": " + ex.Message);
            }

            var root = Path.GetPathRoot(full);
            if (string.IsNullOrWhiteSpace(root))
            {
                return new StorageMountInspectionResult(false, null, null, "Path has no volume root.");
            }

            var normalizedFull = full.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            var normalizedRoot = root.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
            if (!string.Equals(normalizedFull, normalizedRoot, StringComparison.OrdinalIgnoreCase))
            {
                return new StorageMountInspectionResult(
                    false,
                    null,
                    null,
                    "Configured path is not a volume root; refusing fallthrough risk on a nested directory.");
            }

            if (!GetVolumeInformation(root, out var serial, out var fsType, out var error))
            {
                return new StorageMountInspectionResult(false, null, null, error);
            }

            var uuid = serial.ToString("x8");
            if (!string.IsNullOrWhiteSpace(expectedFilesystemUuid)
                && !string.Equals(uuid, expectedFilesystemUuid.Trim(), StringComparison.OrdinalIgnoreCase))
            {
                return new StorageMountInspectionResult(
                    false,
                    uuid,
                    fsType,
                    "Volume serial does not match expected filesystem identity.");
            }

            return new StorageMountInspectionResult(true, uuid, fsType, null);
        }

        private static bool GetVolumeInformation(
            string rootPath,
            out uint serial,
            out string? fsType,
            out string? error)
        {
            serial = 0;
            fsType = null;
            error = null;
            var root = rootPath.EndsWith('\\') || rootPath.EndsWith('/')
                ? rootPath
                : rootPath + Path.DirectorySeparatorChar;
            var volumeName = new StringBuilder(261);
            var fsName = new StringBuilder(261);
            if (!NativeMethods.GetVolumeInformation(
                    root,
                    volumeName,
                    volumeName.Capacity,
                    out serial,
                    out _,
                    out _,
                    fsName,
                    fsName.Capacity))
            {
                error = "GetVolumeInformation failed: " + Marshal.GetLastPInvokeError();
                return false;
            }

            fsType = fsName.ToString();
            return true;
        }

        private static class NativeMethods
        {
            [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
            internal static extern bool GetVolumeInformation(
                string lpRootPathName,
                StringBuilder lpVolumeNameBuffer,
                int nVolumeNameSize,
                out uint lpVolumeSerialNumber,
                out uint lpMaximumComponentLength,
                out uint lpFileSystemFlags,
                StringBuilder lpFileSystemNameBuffer,
                int nFileSystemNameSize);
        }
    }
}

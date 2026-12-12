using System.Runtime.InteropServices;

namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>Selects the platform discovery implementation.</summary>
    internal static class StorageDeviceDiscoveryFactory
    {
        /// <summary>Creates Linux or Windows discovery; throws on unsupported OS.</summary>
        internal static IStorageDeviceDiscovery Create(IFileSystemCapacityProbe capacityProbe)
        {
            ArgumentNullException.ThrowIfNull(capacityProbe);
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                return new LinuxStorageDeviceDiscovery(capacityProbe);
            }

            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                return new WindowsStorageDeviceDiscovery(capacityProbe);
            }

            throw new PlatformNotSupportedException(
                "Storage volume discovery requires Linux or Windows.");
        }

        /// <summary>Creates the platform mount inspector.</summary>
        internal static IStorageMountInspector CreateMountInspector()
        {
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                return new LinuxStorageMountInspector();
            }

            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                return new WindowsStorageMountInspector();
            }

            throw new PlatformNotSupportedException(
                "Storage mount inspection requires Linux or Windows.");
        }
    }
}

using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Storage.Smart.Windows
{
    /// <summary>
    /// Discovers physical disks as <c>\\.\PhysicalDriveN</c> using storage device numbers.
    /// </summary>
    /// <remarks>
    /// Volume serial numbers are never treated as physical WWN/serial. Physical serial/model are
    /// queried via <c>IOCTL_STORAGE_QUERY_PROPERTY</c> when the driver returns them.
    /// </remarks>
    [SupportedOSPlatform("windows")]
    public sealed class WindowsSmartDeviceDiscovery : ISmartDeviceDiscovery
    {
        /// <summary>Volume registry for correlation.</summary>
        private readonly IStorageVolumeRegistry _volumes;

        /// <summary>Creates Windows discovery.</summary>
        public WindowsSmartDeviceDiscovery(IStorageVolumeRegistry volumes)
        {
            ArgumentNullException.ThrowIfNull(volumes);
            _volumes = volumes;
        }

        /// <inheritdoc />
        public string PlatformName => "windows";

        /// <inheritdoc />
        public IReadOnlyList<SmartDevice> Discover(CancellationToken cancellationToken)
        {
            var list = new List<SmartDevice>();
            for (var i = 0; i < 32; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var path = $@"\\.\PhysicalDrive{i}";
                var handle = WindowsSmartNative.CreateFile(
                    path,
                    WindowsSmartNative.GenericRead,
                    WindowsSmartNative.FileShareRead | WindowsSmartNative.FileShareWrite,
                    IntPtr.Zero,
                    WindowsSmartNative.OpenExisting,
                    WindowsSmartNative.FileAttributeNormal,
                    IntPtr.Zero);
                if (handle == WindowsSmartNative.InvalidHandleValue)
                {
                    continue;
                }

                try
                {
                    TryQueryIdentity(handle, out var serial, out var model, out var bus);
                    var protocol = bus.Contains("NVMe", StringComparison.OrdinalIgnoreCase)
                        ? SmartDeviceProtocol.Nvme
                        : SmartDeviceProtocol.Ata;
                    var physical = serial is not null
                        ? new PhysicalDeviceIdentity(
                            PhysicalIdentityAvailability.Available,
                            Wwn: null,
                            serial,
                            model,
                            path,
                            ControllerId: null)
                        : PhysicalDeviceIdentity.PlatformUnavailable(path);
                    // PhysicalDriveN only — never open volume GUID paths as physical identity sources.
                    var identity = SmartDeviceIdentity.FromPhysical(physical, protocol);
                    Correlate(identity, out var volumeId, out var generation);
                    list.Add(new SmartDevice(identity, SupportsSmart: true, volumeId, generation));
                }
                finally
                {
                    _ = WindowsSmartNative.CloseHandle(handle);
                }
            }

            return list;
        }

        /// <summary>Matches durable key to a registered volume.</summary>
        /// <param name="identity">Discovered identity.</param>
        /// <param name="volumeId">Correlated volume id.</param>
        /// <param name="generation">Correlated generation.</param>
        private void Correlate(SmartDeviceIdentity identity, out string? volumeId, out int? generation)
        {
            volumeId = null;
            generation = null;
            if (identity.DurableKey is null)
            {
                return;
            }

            foreach (var volume in _volumes.Snapshot())
            {
                if (volume.Physical.DurableKey is not null
                    && string.Equals(volume.Physical.DurableKey, identity.DurableKey, StringComparison.Ordinal))
                {
                    volumeId = volume.VolumeId.Value;
                    generation = volume.Generation;
                    return;
                }
            }
        }

        /// <summary>Queries STORAGE_DEVICE_PROPERTY for serial/model/bus.</summary>
        /// <param name="handle">Open physical drive handle.</param>
        /// <param name="serial">Hardware serial when present.</param>
        /// <param name="model">Product id when present.</param>
        /// <param name="bus">Bus type name hint.</param>
        private static void TryQueryIdentity(IntPtr handle, out string? serial, out string? model, out string bus)
        {
            serial = null;
            model = null;
            bus = string.Empty;
            // STORAGE_PROPERTY_QUERY + STORAGE_DEVICE_DESCRIPTOR — variable length.
            var querySize = Marshal.SizeOf<WindowsSmartNative.StoragePropertyQuery>();
            var outSize = 1024;
            var inPtr = Marshal.AllocHGlobal(querySize);
            var outPtr = Marshal.AllocHGlobal(outSize);
            try
            {
                var query = new WindowsSmartNative.StoragePropertyQuery
                {
                    PropertyId = WindowsSmartNative.StorageDeviceProperty,
                    QueryType = 0,
                };
                Marshal.StructureToPtr(query, inPtr, false);
                var ok = WindowsSmartNative.DeviceIoControl(
                    handle,
                    WindowsSmartNative.IoctlStorageQueryProperty,
                    inPtr,
                    (uint)querySize,
                    outPtr,
                    (uint)outSize,
                    out var returned,
                    IntPtr.Zero);
                if (!ok || returned < 28)
                {
                    return;
                }

                // STORAGE_DEVICE_DESCRIPTOR offsets (Windows SDK):
                // Version(4), Size(4), DeviceType(1), DeviceTypeModifier(1), RemovableMedia(1),
                // CommandQueueing(1), VendorIdOffset(4), ProductIdOffset(4), ProductRevisionOffset(4),
                // SerialNumberOffset(4), BusType(4), ...
                var serialOffset = Marshal.ReadInt32(outPtr, 24);
                var productOffset = Marshal.ReadInt32(outPtr, 16);
                var busType = Marshal.ReadInt32(outPtr, 28);
                bus = busType switch
                {
                    0x11 => "NVMe",
                    0x0B => "SATA",
                    0x08 => "ATA",
                    _ => "Bus" + busType,
                };
                if (serialOffset > 0 && serialOffset < returned)
                {
                    serial = Marshal.PtrToStringAnsi(IntPtr.Add(outPtr, serialOffset))?.Trim();
                }

                if (productOffset > 0 && productOffset < returned)
                {
                    model = Marshal.PtrToStringAnsi(IntPtr.Add(outPtr, productOffset))?.Trim();
                }
            }
            finally
            {
                Marshal.FreeHGlobal(inPtr);
                Marshal.FreeHGlobal(outPtr);
            }
        }
    }
}

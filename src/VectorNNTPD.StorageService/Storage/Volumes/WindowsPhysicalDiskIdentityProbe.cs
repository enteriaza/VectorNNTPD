using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using Microsoft.Win32.SafeHandles;

namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>
    /// Resolves a Windows volume path to a physical disk number and optional hardware serial.
    /// Serial comes from <c>IOCTL_STORAGE_QUERY_PROPERTY</c> on <c>\\.\PhysicalDriveN</c>
    /// (same source SMART discovery uses). Drive letters and volume serials are not physical identity.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal static class WindowsPhysicalDiskIdentityProbe
    {
        /// <summary>Probe result for one volume path.</summary>
        /// <param name="DeviceType">STORAGE_DEVICE_NUMBER.DeviceType.</param>
        /// <param name="DeviceNumber">STORAGE_DEVICE_NUMBER.DeviceNumber (PhysicalDrive index).</param>
        /// <param name="PartitionNumber">STORAGE_DEVICE_NUMBER.PartitionNumber.</param>
        /// <param name="SerialNumber">Hardware serial when the driver returns one.</param>
        /// <param name="Model">Product id when returned.</param>
        /// <param name="PhysicalDrivePath"><c>\\.\PhysicalDriveN</c> locator.</param>
        internal readonly record struct Result(
            uint DeviceType,
            uint DeviceNumber,
            uint PartitionNumber,
            string? SerialNumber,
            string? Model,
            string PhysicalDrivePath);

        /// <summary>
        /// Opens the volume root for <paramref name="fullPath"/>, reads the storage device number,
        /// then queries the corresponding physical drive for serial/model when possible.
        /// </summary>
        internal static bool TryResolveFromVolumePath(string fullPath, out Result result, out string? error)
        {
            result = default;
            error = null;
            var root = Path.GetPathRoot(fullPath);
            if (string.IsNullOrWhiteSpace(root))
            {
                error = "JBOD path has no volume root: " + fullPath;
                return false;
            }

            var volumeRoot = root.EndsWith('\\') ? root : root + "\\";
            var volumeDevice = @"\\.\" + volumeRoot.TrimEnd('\\');
            using var volumeHandle = NativeCreateFile(
                volumeDevice,
                FileAccess.Read,
                FileShare.ReadWrite | FileShare.Delete,
                IntPtr.Zero,
                FileMode.Open,
                0,
                IntPtr.Zero);
            if (volumeHandle.IsInvalid)
            {
                error = "Unable to open volume device '"
                    + volumeDevice
                    + "' (Win32="
                    + Marshal.GetLastPInvokeError().ToString()
                    + ").";
                return false;
            }

            var size = Marshal.SizeOf<STORAGE_DEVICE_NUMBER>();
            var buffer = Marshal.AllocHGlobal(size);
            try
            {
                if (!DeviceIoControl(
                        volumeHandle,
                        IOCTL_STORAGE_GET_DEVICE_NUMBER,
                        IntPtr.Zero,
                        0,
                        buffer,
                        (uint)size,
                        out _,
                        IntPtr.Zero))
                {
                    error = "IOCTL_STORAGE_GET_DEVICE_NUMBER failed for '"
                        + volumeDevice
                        + "' (Win32="
                        + Marshal.GetLastPInvokeError().ToString()
                        + ").";
                    return false;
                }

                var number = Marshal.PtrToStructure<STORAGE_DEVICE_NUMBER>(buffer);
                var physicalPath = @"\\.\PhysicalDrive" + number.DeviceNumber.ToString();
                TryQuerySerial(physicalPath, out var serial, out var model);
                result = new Result(
                    number.DeviceType,
                    number.DeviceNumber,
                    number.PartitionNumber,
                    serial,
                    model,
                    physicalPath);
                return true;
            }
            finally
            {
                Marshal.FreeHGlobal(buffer);
            }
        }

        /// <summary>
        /// Builds a <see cref="PhysicalDeviceIdentity"/> from a probe result (serial-based durable key).
        /// </summary>
        internal static PhysicalDeviceIdentity ToPhysicalIdentity(in Result probe)
        {
            if (string.IsNullOrWhiteSpace(probe.SerialNumber))
            {
                return PhysicalDeviceIdentity.PlatformUnavailable(probe.PhysicalDrivePath);
            }

            return new PhysicalDeviceIdentity(
                PhysicalIdentityAvailability.Available,
                Wwn: null,
                probe.SerialNumber,
                probe.Model,
                probe.PhysicalDrivePath,
                ControllerId: null);
        }

        private static void TryQuerySerial(string physicalDrivePath, out string? serial, out string? model)
        {
            serial = null;
            model = null;
            using var handle = NativeCreateFile(
                physicalDrivePath,
                FileAccess.Read,
                FileShare.ReadWrite | FileShare.Delete,
                IntPtr.Zero,
                FileMode.Open,
                0,
                IntPtr.Zero);
            if (handle.IsInvalid)
            {
                return;
            }

            var querySize = Marshal.SizeOf<STORAGE_PROPERTY_QUERY>();
            const int outSize = 1024;
            var inPtr = Marshal.AllocHGlobal(querySize);
            var outPtr = Marshal.AllocHGlobal(outSize);
            try
            {
                var query = new STORAGE_PROPERTY_QUERY
                {
                    PropertyId = StorageDeviceProperty,
                    QueryType = 0,
                };
                Marshal.StructureToPtr(query, inPtr, false);
                if (!DeviceIoControl(
                        handle,
                        IOCTL_STORAGE_QUERY_PROPERTY,
                        inPtr,
                        (uint)querySize,
                        outPtr,
                        (uint)outSize,
                        out var returned,
                        IntPtr.Zero)
                    || returned < 28)
                {
                    return;
                }

                var serialOffset = Marshal.ReadInt32(outPtr, 24);
                var productOffset = Marshal.ReadInt32(outPtr, 16);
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

        private const uint IOCTL_STORAGE_GET_DEVICE_NUMBER = 0x002d1080;
        private const uint IOCTL_STORAGE_QUERY_PROPERTY = 0x002d1400;
        private const uint StorageDeviceProperty = 0;

        [StructLayout(LayoutKind.Sequential)]
        private struct STORAGE_DEVICE_NUMBER
        {
            public uint DeviceType;
            public uint DeviceNumber;
            public uint PartitionNumber;
        }

        [StructLayout(LayoutKind.Sequential)]
        private struct STORAGE_PROPERTY_QUERY
        {
            public uint PropertyId;
            public uint QueryType;
            public byte AdditionalParameters;
        }

        [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode, EntryPoint = "CreateFileW")]
        private static extern SafeFileHandle NativeCreateFile(
            string lpFileName,
            FileAccess dwDesiredAccess,
            FileShare dwShareMode,
            IntPtr lpSecurityAttributes,
            FileMode dwCreationDisposition,
            int dwFlagsAndAttributes,
            IntPtr hTemplateFile);

        [DllImport("kernel32.dll", SetLastError = true)]
        private static extern bool DeviceIoControl(
            SafeFileHandle hDevice,
            uint dwIoControlCode,
            IntPtr lpInBuffer,
            uint nInBufferSize,
            IntPtr lpOutBuffer,
            uint nOutBufferSize,
            out uint lpBytesReturned,
            IntPtr lpOverlapped);
    }
}

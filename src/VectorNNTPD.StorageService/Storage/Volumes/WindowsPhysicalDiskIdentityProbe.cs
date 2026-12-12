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
        /// <param name="fullPath">Fully qualified volume path (drive root or volume mount).</param>
        /// <param name="result">Filled on success.</param>
        /// <param name="error">Non-secret failure reason when the method returns <see langword="false"/>.</param>
        /// <returns><see langword="true"/> when the device number was obtained.</returns>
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
        /// <param name="probe">Successful probe result.</param>
        /// <returns>
        /// <see cref="PhysicalIdentityAvailability.Available"/> when a serial is present; otherwise
        /// <see cref="PhysicalDeviceIdentity.PlatformUnavailable"/>.
        /// </returns>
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

        /// <summary>
        /// Best-effort serial/model query on <paramref name="physicalDrivePath"/>; leaves outputs null on failure.
        /// </summary>
        /// <param name="physicalDrivePath"><c>\\.\PhysicalDriveN</c> path.</param>
        /// <param name="serial">Hardware serial when returned by the driver.</param>
        /// <param name="model">Product identifier when returned by the driver.</param>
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

        /// <summary><c>IOCTL_STORAGE_GET_DEVICE_NUMBER</c>.</summary>
        private const uint IOCTL_STORAGE_GET_DEVICE_NUMBER = 0x002d1080;

        /// <summary><c>IOCTL_STORAGE_QUERY_PROPERTY</c>.</summary>
        private const uint IOCTL_STORAGE_QUERY_PROPERTY = 0x002d1400;

        /// <summary><c>StorageDeviceProperty</c> property id.</summary>
        private const uint StorageDeviceProperty = 0;

        /// <summary>Native <c>STORAGE_DEVICE_NUMBER</c>.</summary>
        [StructLayout(LayoutKind.Sequential)]
        private struct STORAGE_DEVICE_NUMBER
        {
            /// <summary>Device type.</summary>
            public uint DeviceType;

            /// <summary>Physical drive number.</summary>
            public uint DeviceNumber;

            /// <summary>Partition number on that drive.</summary>
            public uint PartitionNumber;
        }

        /// <summary>Native <c>STORAGE_PROPERTY_QUERY</c> header (variable tail unused here).</summary>
        [StructLayout(LayoutKind.Sequential)]
        private struct STORAGE_PROPERTY_QUERY
        {
            /// <summary>Property identifier.</summary>
            public uint PropertyId;

            /// <summary>Query type (0 = PropertyStandardQuery).</summary>
            public uint QueryType;

            /// <summary>First additional-parameters byte.</summary>
            public byte AdditionalParameters;
        }

        /// <summary>Opens a device via <c>CreateFileW</c>.</summary>
        /// <param name="lpFileName">Device path.</param>
        /// <param name="dwDesiredAccess">Desired access.</param>
        /// <param name="dwShareMode">Share mode.</param>
        /// <param name="lpSecurityAttributes">Security attributes (usually null).</param>
        /// <param name="dwCreationDisposition">Creation disposition.</param>
        /// <param name="dwFlagsAndAttributes">Flags and attributes.</param>
        /// <param name="hTemplateFile">Template handle (usually null).</param>
        /// <returns>Safe handle; check <see cref="SafeFileHandle.IsInvalid"/>.</returns>
        [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode, EntryPoint = "CreateFileW")]
        private static extern SafeFileHandle NativeCreateFile(
            string lpFileName,
            FileAccess dwDesiredAccess,
            FileShare dwShareMode,
            IntPtr lpSecurityAttributes,
            FileMode dwCreationDisposition,
            int dwFlagsAndAttributes,
            IntPtr hTemplateFile);

        /// <summary>Sends a control code to a device handle.</summary>
        /// <param name="hDevice">Open device handle.</param>
        /// <param name="dwIoControlCode">IOCTL code.</param>
        /// <param name="lpInBuffer">Optional input buffer.</param>
        /// <param name="nInBufferSize">Input size in bytes.</param>
        /// <param name="lpOutBuffer">Optional output buffer.</param>
        /// <param name="nOutBufferSize">Output size in bytes.</param>
        /// <param name="lpBytesReturned">Bytes written to the output buffer.</param>
        /// <param name="lpOverlapped">Overlapped pointer (null for synchronous).</param>
        /// <returns><see langword="true"/> on success.</returns>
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

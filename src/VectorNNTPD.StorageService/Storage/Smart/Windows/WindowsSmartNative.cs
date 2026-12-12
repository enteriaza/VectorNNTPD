using System.Runtime.InteropServices;
using System.Runtime.Versioning;

namespace VectorNNTPD.StorageService.Storage.Smart.Windows
{
    /// <summary>Windows DeviceIoControl constants and structures for ATA/NVMe SMART.</summary>
    /// <remarks>
    /// <see cref="AtaPassThroughEx"/> uses explicit x64 offsets matching <c>ATA_PASS_THROUGH_EX</c>
    /// (ULONG_PTR aligned). Volume handles must not be opened as physical disks for identity.
    /// </remarks>
    [SupportedOSPlatform("windows")]
    internal static class WindowsSmartNative
    {
        /// <summary>Win32 invalid handle sentinel (<c>INVALID_HANDLE_VALUE</c>).</summary>
        internal static readonly IntPtr InvalidHandleValue = new(-1);

        /// <summary><c>GENERIC_READ</c> desired access.</summary>
        internal const uint GenericRead = 0x80000000;

        /// <summary><c>GENERIC_WRITE</c> desired access.</summary>
        internal const uint GenericWrite = 0x40000000;

        /// <summary>
        /// <c>IOCTL_ATA_PASS_THROUGH</c> is defined with <c>FILE_READ_ACCESS | FILE_WRITE_ACCESS</c>,
        /// so the device handle must be opened with read and write desired access even for
        /// read-only SMART feature commands.
        /// </summary>
        internal const uint GenericReadWrite = GenericRead | GenericWrite;

        /// <summary><c>FILE_SHARE_READ</c>.</summary>
        internal const uint FileShareRead = 0x00000001;

        /// <summary><c>FILE_SHARE_WRITE</c>.</summary>
        internal const uint FileShareWrite = 0x00000002;

        /// <summary><c>OPEN_EXISTING</c> creation disposition.</summary>
        internal const uint OpenExisting = 3;

        /// <summary><c>FILE_ATTRIBUTE_NORMAL</c>.</summary>
        internal const uint FileAttributeNormal = 0x80;

        /// <summary>
        /// <c>IOCTL_ATA_PASS_THROUGH</c> =
        /// <c>CTL_CODE(IOCTL_SCSI_BASE, 0x040b, METHOD_BUFFERED, FILE_READ_ACCESS | FILE_WRITE_ACCESS)</c>.
        /// </summary>
        internal const uint IoctlAtaPassThrough = 0x0004D02C;

        /// <summary><c>IOCTL_STORAGE_QUERY_PROPERTY</c>.</summary>
        internal const uint IoctlStorageQueryProperty = 0x002D1400;

        /// <summary><c>IOCTL_STORAGE_GET_DEVICE_NUMBER</c>.</summary>
        internal const uint IoctlStorageGetDeviceNumber = 0x002D1080;

        /// <summary>ATA pass-through flag: data-in transfer.</summary>
        internal const byte AtaFlagsDataIn = 0x02;

        /// <summary>ATA pass-through flag: data-out transfer.</summary>
        internal const byte AtaFlagsDataOut = 0x01;

        /// <summary>ATA command register value for SMART feature set (<c>0xB0</c>).</summary>
        internal const byte SmartCommand = 0xB0;

        /// <summary>SMART feature: READ DATA (<c>0xD0</c>).</summary>
        internal const byte SmartReadData = 0xD0;

        /// <summary>SMART feature: READ THRESHOLDS (<c>0xD1</c>).</summary>
        internal const byte SmartReadThresholds = 0xD1;

        /// <summary>SMART feature: RETURN STATUS (<c>0xDA</c>).</summary>
        internal const byte SmartReturnStatus = 0xDA;

        /// <summary><c>StorageDeviceProperty</c> property id.</summary>
        internal const uint StorageDeviceProperty = 0;

        /// <summary><c>StorageAdapterProtocolSpecificProperty</c> property id (NVMe health paths).</summary>
        internal const uint StorageAdapterProtocolSpecificProperty = 49;

        /// <summary><c>StorageDeviceProtocolSpecificProperty</c> property id (NVMe health paths).</summary>
        internal const uint StorageDeviceProtocolSpecificProperty = 50;

        /// <summary>
        /// Windows x64 layout of <c>ATA_PASS_THROUGH_EX</c> with inline task-file arrays.
        /// </summary>
        /// <remarks>
        /// Explicit layout size is 48 bytes including ULONG_PTR padding before
        /// <see cref="DataBufferOffset"/>. Field offsets must match the native structure.
        /// </remarks>
        [StructLayout(LayoutKind.Explicit, Size = 48)]
        internal struct AtaPassThroughEx
        {
            /// <summary>Size of this structure in bytes (must be set by the caller).</summary>
            [FieldOffset(0)] public ushort Length;

            /// <summary>ATA flags (for example <see cref="AtaFlagsDataIn"/>).</summary>
            [FieldOffset(2)] public ushort AtaFlags;

            /// <summary>SCSI path id (usually 0).</summary>
            [FieldOffset(4)] public byte PathId;

            /// <summary>SCSI target id (usually 0).</summary>
            [FieldOffset(5)] public byte TargetId;

            /// <summary>SCSI LUN (usually 0).</summary>
            [FieldOffset(6)] public byte Lun;

            /// <summary>Reserved byte.</summary>
            [FieldOffset(7)] public byte ReservedAsUchar;

            /// <summary>Data transfer length in bytes.</summary>
            [FieldOffset(8)] public uint DataTransferLength;

            /// <summary>Timeout in seconds.</summary>
            [FieldOffset(12)] public uint TimeOutValue;

            /// <summary>Reserved ULONG.</summary>
            [FieldOffset(16)] public uint ReservedAsUlong;

            /// <summary>
            /// Offset from the start of the input buffer to the data region (ULONG_PTR aligned).
            /// </summary>
            [FieldOffset(24)] public ulong DataBufferOffset;

            /// <summary>Previous task-file byte 0 (features / error).</summary>
            [FieldOffset(32)] public byte Prev0;

            /// <summary>Previous task-file byte 1 (sector count).</summary>
            [FieldOffset(33)] public byte Prev1;

            /// <summary>Previous task-file byte 2 (LBA low).</summary>
            [FieldOffset(34)] public byte Prev2;

            /// <summary>Previous task-file byte 3 (LBA mid).</summary>
            [FieldOffset(35)] public byte Prev3;

            /// <summary>Previous task-file byte 4 (LBA high).</summary>
            [FieldOffset(36)] public byte Prev4;

            /// <summary>Previous task-file byte 5 (device).</summary>
            [FieldOffset(37)] public byte Prev5;

            /// <summary>Previous task-file byte 6 (command / status).</summary>
            [FieldOffset(38)] public byte Prev6;

            /// <summary>Previous task-file byte 7 (reserved).</summary>
            [FieldOffset(39)] public byte Prev7;

            /// <summary>Current task-file byte 0 (features).</summary>
            [FieldOffset(40)] public byte Curr0;

            /// <summary>Current task-file byte 1 (sector count).</summary>
            [FieldOffset(41)] public byte Curr1;

            /// <summary>Current task-file byte 2 (LBA low / cylinder low for SMART).</summary>
            [FieldOffset(42)] public byte Curr2;

            /// <summary>Current task-file byte 3 (LBA mid / cylinder high for SMART).</summary>
            [FieldOffset(43)] public byte Curr3;

            /// <summary>Current task-file byte 4 (LBA high).</summary>
            [FieldOffset(44)] public byte Curr4;

            /// <summary>Current task-file byte 5 (device).</summary>
            [FieldOffset(45)] public byte Curr5;

            /// <summary>Current task-file byte 6 (command).</summary>
            [FieldOffset(46)] public byte Curr6;

            /// <summary>Current task-file byte 7 (reserved).</summary>
            [FieldOffset(47)] public byte Curr7;
        }

        /// <summary>Input for <see cref="IoctlStorageQueryProperty"/>.</summary>
        [StructLayout(LayoutKind.Sequential)]
        internal struct StoragePropertyQuery
        {
            /// <summary>Property identifier (for example <see cref="StorageDeviceProperty"/>).</summary>
            public uint PropertyId;

            /// <summary>Query type (0 = PropertyStandardQuery).</summary>
            public uint QueryType;

            /// <summary>First byte of additional parameters (variable-length tail follows in buffers).</summary>
            public byte AdditionalParameters;
        }

        /// <summary>Output of <see cref="IoctlStorageGetDeviceNumber"/>.</summary>
        [StructLayout(LayoutKind.Sequential)]
        internal struct StorageDeviceNumber
        {
            /// <summary>STORAGE_DEVICE_NUMBER.DeviceType.</summary>
            public uint DeviceType;

            /// <summary>STORAGE_DEVICE_NUMBER.DeviceNumber (PhysicalDrive index).</summary>
            public uint DeviceNumber;

            /// <summary>STORAGE_DEVICE_NUMBER.PartitionNumber.</summary>
            public uint PartitionNumber;
        }

        /// <summary>Opens or creates a file/device handle (<c>CreateFileW</c>).</summary>
        /// <param name="lpFileName">Device path (for example <c>\\.\PhysicalDrive0</c>).</param>
        /// <param name="dwDesiredAccess">Desired access mask.</param>
        /// <param name="dwShareMode">Share mode.</param>
        /// <param name="lpSecurityAttributes">Optional security attributes (usually null).</param>
        /// <param name="dwCreationDisposition">Creation disposition (<see cref="OpenExisting"/>).</param>
        /// <param name="dwFlagsAndAttributes">Flags and attributes.</param>
        /// <param name="hTemplateFile">Template handle (usually null).</param>
        /// <returns>Handle on success; <see cref="InvalidHandleValue"/> on failure.</returns>
        [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
        internal static extern IntPtr CreateFile(
            string lpFileName,
            uint dwDesiredAccess,
            uint dwShareMode,
            IntPtr lpSecurityAttributes,
            uint dwCreationDisposition,
            uint dwFlagsAndAttributes,
            IntPtr hTemplateFile);

        /// <summary>Closes an open handle.</summary>
        /// <param name="hObject">Handle to close.</param>
        /// <returns><see langword="true"/> on success.</returns>
        [DllImport("kernel32.dll", SetLastError = true)]
        internal static extern bool CloseHandle(IntPtr hObject);

        /// <summary>Sends a control code to a device.</summary>
        /// <param name="hDevice">Open device handle.</param>
        /// <param name="dwIoControlCode">IOCTL code.</param>
        /// <param name="lpInBuffer">Optional input buffer.</param>
        /// <param name="nInBufferSize">Input buffer size in bytes.</param>
        /// <param name="lpOutBuffer">Optional output buffer.</param>
        /// <param name="nOutBufferSize">Output buffer size in bytes.</param>
        /// <param name="lpBytesReturned">Bytes written to the output buffer.</param>
        /// <param name="lpOverlapped">Optional overlapped structure (synchronous callers pass null).</param>
        /// <returns><see langword="true"/> on success.</returns>
        [DllImport("kernel32.dll", SetLastError = true)]
        internal static extern bool DeviceIoControl(
            IntPtr hDevice,
            uint dwIoControlCode,
            IntPtr lpInBuffer,
            uint nInBufferSize,
            IntPtr lpOutBuffer,
            uint nOutBufferSize,
            out uint lpBytesReturned,
            IntPtr lpOverlapped);
    }
}

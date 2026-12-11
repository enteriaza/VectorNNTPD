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
        internal static readonly IntPtr InvalidHandleValue = new(-1);

        internal const uint GenericRead = 0x80000000;
        internal const uint GenericWrite = 0x40000000;

        /// <summary>
        /// <c>IOCTL_ATA_PASS_THROUGH</c> is defined with <c>FILE_READ_ACCESS | FILE_WRITE_ACCESS</c>,
        /// so the device handle must be opened with read and write desired access even for
        /// read-only SMART feature commands.
        /// </summary>
        internal const uint GenericReadWrite = GenericRead | GenericWrite;

        internal const uint FileShareRead = 0x00000001;
        internal const uint FileShareWrite = 0x00000002;
        internal const uint OpenExisting = 3;
        internal const uint FileAttributeNormal = 0x80;

        // IOCTL_ATA_PASS_THROUGH = CTL_CODE(IOCTL_SCSI_BASE, 0x040b, METHOD_BUFFERED, FILE_READ_ACCESS | FILE_WRITE_ACCESS)
        internal const uint IoctlAtaPassThrough = 0x0004D02C;
        internal const uint IoctlStorageQueryProperty = 0x002D1400;
        internal const uint IoctlStorageGetDeviceNumber = 0x002D1080;

        internal const byte AtaFlagsDataIn = 0x02;
        internal const byte AtaFlagsDataOut = 0x01;
        internal const byte SmartCommand = 0xB0;
        internal const byte SmartReadData = 0xD0;
        internal const byte SmartReadThresholds = 0xD1;
        internal const byte SmartReturnStatus = 0xDA;

        internal const uint StorageDeviceProperty = 0;
        internal const uint StorageAdapterProtocolSpecificProperty = 49;
        internal const uint StorageDeviceProtocolSpecificProperty = 50;

        /// <summary>
        /// Windows x64 layout of <c>ATA_PASS_THROUGH_EX</c> with inline task-file arrays.
        /// </summary>
        [StructLayout(LayoutKind.Explicit, Size = 48)]
        internal struct AtaPassThroughEx
        {
            [FieldOffset(0)] public ushort Length;
            [FieldOffset(2)] public ushort AtaFlags;
            [FieldOffset(4)] public byte PathId;
            [FieldOffset(5)] public byte TargetId;
            [FieldOffset(6)] public byte Lun;
            [FieldOffset(7)] public byte ReservedAsUchar;
            [FieldOffset(8)] public uint DataTransferLength;
            [FieldOffset(12)] public uint TimeOutValue;
            [FieldOffset(16)] public uint ReservedAsUlong;
            // 4 bytes padding for ULONG_PTR alignment on x64
            [FieldOffset(24)] public ulong DataBufferOffset;
            [FieldOffset(32)] public byte Prev0;
            [FieldOffset(33)] public byte Prev1;
            [FieldOffset(34)] public byte Prev2;
            [FieldOffset(35)] public byte Prev3;
            [FieldOffset(36)] public byte Prev4;
            [FieldOffset(37)] public byte Prev5;
            [FieldOffset(38)] public byte Prev6;
            [FieldOffset(39)] public byte Prev7;
            [FieldOffset(40)] public byte Curr0;
            [FieldOffset(41)] public byte Curr1;
            [FieldOffset(42)] public byte Curr2;
            [FieldOffset(43)] public byte Curr3;
            [FieldOffset(44)] public byte Curr4;
            [FieldOffset(45)] public byte Curr5;
            [FieldOffset(46)] public byte Curr6;
            [FieldOffset(47)] public byte Curr7;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct StoragePropertyQuery
        {
            public uint PropertyId;
            public uint QueryType;
            public byte AdditionalParameters;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct StorageDeviceNumber
        {
            public uint DeviceType;
            public uint DeviceNumber;
            public uint PartitionNumber;
        }

        [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
        internal static extern IntPtr CreateFile(
            string lpFileName,
            uint dwDesiredAccess,
            uint dwShareMode,
            IntPtr lpSecurityAttributes,
            uint dwCreationDisposition,
            uint dwFlagsAndAttributes,
            IntPtr hTemplateFile);

        [DllImport("kernel32.dll", SetLastError = true)]
        internal static extern bool CloseHandle(IntPtr hObject);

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

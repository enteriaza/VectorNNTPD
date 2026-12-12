using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using VectorNNTPD.StorageService.Storage.Smart;

namespace VectorNNTPD.StorageService.Storage.Smart.Linux
{
    /// <summary>Linux SG_IO / NVMe ioctl constants and structures for SMART pass-through.</summary>
    [SupportedOSPlatform("linux")]
    internal static class LinuxSmartNative
    {
        internal const uint SgDxferNone = 0;
        internal const uint SgDxferToDev = 1;
        internal const uint SgDxferFromDev = 2;
        /// <summary>
        /// Linux <c>SG_IO</c> is a fixed magic (<c>0x2285</c>), not a sized <c>_IOWR</c> encoding.
        /// Portable across architectures that expose the SCSI generic ioctl.
        /// </summary>
        internal const int SgIo = 0x2285;

        // ATA PASS-THROUGH (16) CDB (SAT)
        internal const byte AtaPassThrough16 = 0x85;
        internal const byte AtaProtocolNonData = 3;
        internal const byte AtaProtocolPioDataIn = 4;
        internal const byte SmartCommand = 0xB0;
        internal const byte SmartReadData = 0xD0;
        internal const byte SmartReadThresholds = 0xD1;
        internal const byte SmartReturnStatus = 0xDA;
        internal const byte SmartFeatureCylinderLow = 0x4F;
        internal const byte SmartFeatureCylinderHigh = 0xC2;

        /// <summary>
        /// SG_IO sense buffer capacity. Larger than the historical 32-byte allocation so
        /// descriptor-format ATA status return data beyond the first 32 bytes can be captured.
        /// Callers must still bound parsing to <see cref="SgIoHdr.SbLenWr"/>, not this capacity.
        /// </summary>
        internal const int SenseBufferLength = 64;

        internal const byte NvmeAdminGetLogPage = 0x02;
        internal const uint NvmeSmartLogLid = 0x02;

        /// <summary>NVMe admin ioctl request for the current process architecture.</summary>
        internal static UIntPtr NvmeIoctlAdminCmd =>
            SmartNativeLayoutContracts.EncodeLinuxIowr(
                (byte)'N',
                0x41,
                Marshal.SizeOf<NvmeAdminCmd>());

        [StructLayout(LayoutKind.Sequential)]
        internal struct SgIoHdr
        {
            public int InterfaceId; // 'S' << 8
            public int DxferDirection;
            public byte CmdLen;
            public byte MxSbLen;
            public ushort IovecCount;
            public uint DxferLen;
            public IntPtr Dxferp;
            public IntPtr Cmdp;
            public IntPtr Sbp;
            public uint Timeout; // millis
            public uint Flags;
            public int PackId;
            public IntPtr UsrPtr;
            public byte Status;
            public byte MaskedStatus;
            public byte MsgStatus;
            public byte SbLenWr;
            public ushort HostStatus;
            public ushort DriverStatus;
            public int Resid;
            public uint Duration;
            public uint Info;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct NvmeAdminCmd
        {
            public byte Opcode;
            public byte Flags;
            public ushort Rsvd1;
            public uint NsId;
            public uint Cdw2;
            public uint Cdw3;
            public ulong Metadata;
            public ulong Addr;
            public uint MetadataLen;
            public uint DataLen;
            public uint Cdw10;
            public uint Cdw11;
            public uint Cdw12;
            public uint Cdw13;
            public uint Cdw14;
            public uint Cdw15;
            public uint TimeoutMs;
            public uint Result;
        }

        [DllImport("libc", SetLastError = true)]
        internal static extern int open(string pathname, int flags);

        [DllImport("libc", SetLastError = true)]
        internal static extern int close(int fd);

        [DllImport("libc", SetLastError = true)]
        internal static extern int ioctl(int fd, UIntPtr request, ref SgIoHdr arg);

        [DllImport("libc", SetLastError = true)]
        internal static extern int ioctl(int fd, UIntPtr request, ref NvmeAdminCmd arg);

        internal const int ORdonly = 0;
        internal const int ORdwr = 2;
        internal const int ONonblock = 0x800; // may differ on some arch; used best-effort
    }
}

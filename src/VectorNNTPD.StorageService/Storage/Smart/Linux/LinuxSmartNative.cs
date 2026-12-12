using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using VectorNNTPD.StorageService.Storage.Smart;

namespace VectorNNTPD.StorageService.Storage.Smart.Linux
{
    /// <summary>Linux SG_IO / NVMe ioctl constants and structures for SMART pass-through.</summary>
    /// <remarks>
    /// No smartctl or shell. Layout sizes are asserted by
    /// <see cref="SmartNativeLayoutContracts"/> so x64/ARM64 packing stays explicit.
    /// </remarks>
    [SupportedOSPlatform("linux")]
    internal static class LinuxSmartNative
    {
        /// <summary>SG_IO transfer direction: no data phase.</summary>
        internal const uint SgDxferNone = 0;

        /// <summary>SG_IO transfer direction: host to device.</summary>
        internal const uint SgDxferToDev = 1;

        /// <summary>SG_IO transfer direction: device to host (SMART READ DATA / thresholds).</summary>
        internal const uint SgDxferFromDev = 2;

        /// <summary>
        /// Linux <c>SG_IO</c> is a fixed magic (<c>0x2285</c>), not a sized <c>_IOWR</c> encoding.
        /// Portable across architectures that expose the SCSI generic ioctl.
        /// </summary>
        internal const int SgIo = 0x2285;

        /// <summary>SCSI ATA PASS-THROUGH (16) operation code (SAT).</summary>
        internal const byte AtaPassThrough16 = 0x85;

        /// <summary>ATA protocol field: non-data command (SMART RETURN STATUS).</summary>
        internal const byte AtaProtocolNonData = 3;

        /// <summary>ATA protocol field: PIO data-in (SMART READ DATA / thresholds).</summary>
        internal const byte AtaProtocolPioDataIn = 4;

        /// <summary>ATA command register value for SMART feature set (<c>0xB0</c>).</summary>
        internal const byte SmartCommand = 0xB0;

        /// <summary>SMART feature: READ DATA (<c>0xD0</c>).</summary>
        internal const byte SmartReadData = 0xD0;

        /// <summary>SMART feature: READ THRESHOLDS (<c>0xD1</c>).</summary>
        internal const byte SmartReadThresholds = 0xD1;

        /// <summary>SMART feature: RETURN STATUS (<c>0xDA</c>).</summary>
        internal const byte SmartReturnStatus = 0xDA;

        /// <summary>Required cylinder-low magic for SMART feature commands (<c>0x4F</c>).</summary>
        internal const byte SmartFeatureCylinderLow = 0x4F;

        /// <summary>Required cylinder-high magic for SMART feature commands (<c>0xC2</c>).</summary>
        internal const byte SmartFeatureCylinderHigh = 0xC2;

        /// <summary>
        /// SG_IO sense buffer capacity. Larger than the historical 32-byte allocation so
        /// descriptor-format ATA status return data beyond the first 32 bytes can be captured.
        /// Callers must still bound parsing to <see cref="SgIoHdr.SbLenWr"/>, not this capacity.
        /// </summary>
        internal const int SenseBufferLength = 64;

        /// <summary>NVMe admin opcode: Get Log Page.</summary>
        internal const byte NvmeAdminGetLogPage = 0x02;

        /// <summary>NVMe SMART / Health Information Log identifier (<c>0x02</c>).</summary>
        internal const uint NvmeSmartLogLid = 0x02;

        /// <summary>NVMe admin ioctl request for the current process architecture.</summary>
        /// <value>
        /// <c>_IOWR('N', 0x41, sizeof(nvme_admin_cmd))</c> encoded for the marshaled
        /// <see cref="NvmeAdminCmd"/> size.
        /// </value>
        internal static UIntPtr NvmeIoctlAdminCmd =>
            SmartNativeLayoutContracts.EncodeLinuxIowr(
                (byte)'N',
                0x41,
                Marshal.SizeOf<NvmeAdminCmd>());

        /// <summary>
        /// Marshaled <c>struct sg_io_hdr</c> for SCSI generic pass-through (64-bit layout).
        /// </summary>
        [StructLayout(LayoutKind.Sequential)]
        internal struct SgIoHdr
        {
            /// <summary>Interface identifier; must be <c>'S' &lt;&lt; 8</c>.</summary>
            public int InterfaceId;

            /// <summary>Data transfer direction (<see cref="SgDxferNone"/> / ToDev / FromDev).</summary>
            public int DxferDirection;

            /// <summary>CDB length in bytes.</summary>
            public byte CmdLen;

            /// <summary>Maximum sense-buffer length supplied by the caller.</summary>
            public byte MxSbLen;

            /// <summary>Scatter/gather iovec count (0 when using a single buffer).</summary>
            public ushort IovecCount;

            /// <summary>Data transfer length in bytes.</summary>
            public uint DxferLen;

            /// <summary>Pointer to the data buffer (or iovec).</summary>
            public IntPtr Dxferp;

            /// <summary>Pointer to the CDB.</summary>
            public IntPtr Cmdp;

            /// <summary>Pointer to the sense buffer.</summary>
            public IntPtr Sbp;

            /// <summary>Command timeout in milliseconds.</summary>
            public uint Timeout;

            /// <summary>SG_IO flags (normally 0 for SMART).</summary>
            public uint Flags;

            /// <summary>Caller-defined pack identifier (unused by StorageService).</summary>
            public int PackId;

            /// <summary>Caller-defined user pointer (unused by StorageService).</summary>
            public IntPtr UsrPtr;

            /// <summary>SCSI status byte returned by the device.</summary>
            public byte Status;

            /// <summary>Masked SCSI status.</summary>
            public byte MaskedStatus;

            /// <summary>Message status from the mid-layer.</summary>
            public byte MsgStatus;

            /// <summary>Actual sense bytes written; bounds sense parsing.</summary>
            public byte SbLenWr;

            /// <summary>Host-adapter status word.</summary>
            public ushort HostStatus;

            /// <summary>Driver status word.</summary>
            public ushort DriverStatus;

            /// <summary>Residual underrun/overrun byte count.</summary>
            public int Resid;

            /// <summary>Command duration in milliseconds (kernel-filled).</summary>
            public uint Duration;

            /// <summary>Information / result flags from SG_IO.</summary>
            public uint Info;
        }

        /// <summary>
        /// Marshaled <c>struct nvme_admin_cmd</c> for NVMe admin Get Log Page (SMART health).
        /// </summary>
        [StructLayout(LayoutKind.Sequential)]
        internal struct NvmeAdminCmd
        {
            /// <summary>Admin opcode (<see cref="NvmeAdminGetLogPage"/>).</summary>
            public byte Opcode;

            /// <summary>Command flags.</summary>
            public byte Flags;

            /// <summary>Reserved.</summary>
            public ushort Rsvd1;

            /// <summary>Namespace identifier (0 or 0xFFFFFFFF for controller-wide SMART log).</summary>
            public uint NsId;

            /// <summary>Command dword 2.</summary>
            public uint Cdw2;

            /// <summary>Command dword 3.</summary>
            public uint Cdw3;

            /// <summary>Metadata buffer address (unused for SMART log).</summary>
            public ulong Metadata;

            /// <summary>Data buffer address for the log page.</summary>
            public ulong Addr;

            /// <summary>Metadata length in bytes.</summary>
            public uint MetadataLen;

            /// <summary>Data transfer length in bytes.</summary>
            public uint DataLen;

            /// <summary>Command dword 10 (log page id / NUMDL).</summary>
            public uint Cdw10;

            /// <summary>Command dword 11 (NUMDU / log-specific).</summary>
            public uint Cdw11;

            /// <summary>Command dword 12.</summary>
            public uint Cdw12;

            /// <summary>Command dword 13.</summary>
            public uint Cdw13;

            /// <summary>Command dword 14.</summary>
            public uint Cdw14;

            /// <summary>Command dword 15.</summary>
            public uint Cdw15;

            /// <summary>Timeout in milliseconds.</summary>
            public uint TimeoutMs;

            /// <summary>Command completion result dword (kernel-filled).</summary>
            public uint Result;
        }

        /// <summary>Opens a device node; returns a file descriptor or -1 on failure.</summary>
        /// <param name="pathname">Absolute device path (for example <c>/dev/sda</c>).</param>
        /// <param name="flags">Open flags (<see cref="ORdonly"/>, <see cref="ORdwr"/>, <see cref="ONonblock"/>).</param>
        /// <returns>Non-negative file descriptor on success; -1 with errno on failure.</returns>
        [DllImport("libc", SetLastError = true)]
        internal static extern int open(string pathname, int flags);

        /// <summary>Closes a file descriptor previously returned by <see cref="open"/>.</summary>
        /// <param name="fd">File descriptor to close.</param>
        /// <returns>0 on success; -1 with errno on failure.</returns>
        [DllImport("libc", SetLastError = true)]
        internal static extern int close(int fd);

        /// <summary>Issues <c>SG_IO</c> with an <see cref="SgIoHdr"/> argument.</summary>
        /// <param name="fd">Open device file descriptor.</param>
        /// <param name="request">Ioctl request; typically <see cref="SgIo"/> cast to <see cref="UIntPtr"/>.</param>
        /// <param name="arg">Pass-through header (updated in place with status/sense).</param>
        /// <returns>0 on success; -1 with errno on failure.</returns>
        [DllImport("libc", SetLastError = true)]
        internal static extern int ioctl(int fd, UIntPtr request, ref SgIoHdr arg);

        /// <summary>Issues an NVMe admin ioctl with an <see cref="NvmeAdminCmd"/> argument.</summary>
        /// <param name="fd">Open NVMe character/block device file descriptor.</param>
        /// <param name="request">Ioctl request; typically <see cref="NvmeIoctlAdminCmd"/>.</param>
        /// <param name="arg">Admin command structure (updated in place with result).</param>
        /// <returns>0 on success; -1 with errno on failure.</returns>
        [DllImport("libc", SetLastError = true)]
        internal static extern int ioctl(int fd, UIntPtr request, ref NvmeAdminCmd arg);

        /// <summary><c>O_RDONLY</c> open flag.</summary>
        internal const int ORdonly = 0;

        /// <summary><c>O_RDWR</c> open flag (required for some ATA pass-through paths).</summary>
        internal const int ORdwr = 2;

        /// <summary>
        /// <c>O_NONBLOCK</c> open flag. Value is best-effort; some architectures differ.
        /// </summary>
        internal const int ONonblock = 0x800;
    }
}

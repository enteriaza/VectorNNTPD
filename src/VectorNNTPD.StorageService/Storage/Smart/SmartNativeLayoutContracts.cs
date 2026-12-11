namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>
    /// Documented native structure sizes and ioctl encodings shared by Linux/Windows SMART transports.
    /// Kept platform-neutral so layout contracts are unit-testable without OS guards.
    /// </summary>
    public static class SmartNativeLayoutContracts
    {
        /// <summary>Expected <c>sizeof(struct sg_io_hdr)</c> on 64-bit Linux (x64 and ARM64).</summary>
        public const int LinuxSgIoHdrSize64 = 88;

        /// <summary>Linux ATA SG_IO sense-buffer allocation (parsing still bounded by returned length).</summary>
        public const int LinuxSgIoSenseBufferLength = 64;

        /// <summary>Expected <c>sizeof(struct nvme_admin_cmd)</c> on Linux (x64 and ARM64).</summary>
        public const int LinuxNvmeAdminCmdSize = 72;

        /// <summary>Expected marshaled size of Windows x64 <c>ATA_PASS_THROUGH_EX</c>.</summary>
        public const int WindowsAtaPassThroughExSizeX64 = 48;

        /// <summary>
        /// Builds Linux <c>_IOWR(type, nr, size)</c> with a 14-bit size field (portable across x64/ARM64).
        /// </summary>
        public static UIntPtr EncodeLinuxIowr(byte type, byte nr, int size)
        {
            const uint IocRead = 2u;
            const uint IocWrite = 1u;
            const int DirShift = 30;
            const int SizeShift = 16;
            const int TypeShift = 8;
            var dir = IocRead | IocWrite;
            var encoded = (dir << DirShift)
                | ((uint)(size & 0x3FFF) << SizeShift)
                | ((uint)type << TypeShift)
                | nr;
            return (UIntPtr)encoded;
        }

        /// <summary>Canonical NVMe admin ioctl for a 72-byte <c>nvme_admin_cmd</c>.</summary>
        public static UIntPtr LinuxNvmeAdminIoctl => EncodeLinuxIowr((byte)'N', 0x41, LinuxNvmeAdminCmdSize);
    }
}

using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Smart.Linux;
using VectorNNTPD.StorageService.Storage.Smart.Windows;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    /// <summary>
    /// Regresses native ATA/NVMe structure layouts and offsets used by the Windows collector.
    /// </summary>
    public sealed class SmartNativeLayoutTests
    {
        /// <summary>
        /// Verifies linux nvme iowr encoding is portable.
        /// </summary>
        [Fact]
        public void Linux_NvmeIowrEncoding_IsPortable()
        {
            var encoded = SmartNativeLayoutContracts.EncodeLinuxIowr(
                (byte)'N',
                0x41,
                SmartNativeLayoutContracts.LinuxNvmeAdminCmdSize);
            Assert.Equal((UIntPtr)0xC0484E41UL, encoded);
            Assert.Equal(SmartNativeLayoutContracts.LinuxNvmeAdminIoctl, encoded);
        }
        /// <summary>
        /// Verifies ata sense extracts smart cylinders.
        /// </summary>
        [Fact]
        public void AtaSense_ExtractsSmartCylinders()
        {
            var sense = new byte[SmartNativeLayoutContracts.LinuxSgIoSenseBufferLength];
            sense[0] = 0x72; // descriptor format
            sense[7] = 14;
            sense[8] = 0x09; // ATA return descriptor
            sense[9] = 0x0C;
            sense[8 + 9] = 0xF4;
            sense[8 + 11] = 0x2C;

            Assert.True(AtaSmartParser.TryExtractAtaCylindersFromSense(sense.AsSpan(0, 32), out var low, out var high));
            Assert.Equal(0xF4, low);
            Assert.Equal(0x2C, high);
            Assert.Equal(64, SmartNativeLayoutContracts.LinuxSgIoSenseBufferLength);
        }
        /// <summary>
        /// Verifies linux struct sizes when running on linux.
        /// </summary>
        [Fact]
        [SupportedOSPlatform("linux")]
        public void Linux_StructSizes_WhenRunningOnLinux()
        {
            if (!OperatingSystem.IsLinux())
            {
                return;
            }

            Assert.Equal(
                SmartNativeLayoutContracts.LinuxSgIoHdrSize64,
                Marshal.SizeOf<LinuxSmartNative.SgIoHdr>());
            Assert.Equal(
                SmartNativeLayoutContracts.LinuxNvmeAdminCmdSize,
                Marshal.SizeOf<LinuxSmartNative.NvmeAdminCmd>());
            Assert.Equal(
                SmartNativeLayoutContracts.LinuxNvmeAdminIoctl,
                LinuxSmartNative.NvmeIoctlAdminCmd);
            Assert.Equal(
                SmartNativeLayoutContracts.LinuxSgIoSenseBufferLength,
                LinuxSmartNative.SenseBufferLength);
        }
        /// <summary>
        /// Verifies windows ata pass through requires read write desired access.
        /// </summary>
        [Fact]
        [SupportedOSPlatform("windows")]
        public void Windows_AtaPassThrough_RequiresReadWriteDesiredAccess()
        {
            // Live hardware: CreateFile(GENERIC_READ) + IOCTL_ATA_PASS_THROUGH → Win32 5.
            // IOCTL is declared with FILE_READ_ACCESS|FILE_WRITE_ACCESS.
            Assert.Equal(0xC0000000u, WindowsSmartNative.GenericReadWrite);
            Assert.Equal(
                WindowsSmartNative.GenericRead | WindowsSmartNative.GenericWrite,
                WindowsSmartNative.GenericReadWrite);
        }
        /// <summary>
        /// Verifies windows ata pass through ex explicit x64 layout when running on windows.
        /// </summary>
        [Fact]
        [SupportedOSPlatform("windows")]
        public void Windows_AtaPassThroughEx_ExplicitX64Layout_WhenRunningOnWindows()
        {
            if (!OperatingSystem.IsWindows())
            {
                return;
            }

            Assert.Equal(
                SmartNativeLayoutContracts.WindowsAtaPassThroughExSizeX64,
                Marshal.SizeOf<WindowsSmartNative.AtaPassThroughEx>());

            var apt = new WindowsSmartNative.AtaPassThroughEx
            {
                Length = 48,
                AtaFlags = WindowsSmartNative.AtaFlagsDataIn,
                DataTransferLength = 512,
                TimeOutValue = 15,
                DataBufferOffset = 48,
                Curr0 = WindowsSmartNative.SmartReadData,
                Curr1 = 1,
                Curr3 = 0x4F,
                Curr4 = 0xC2,
                Curr6 = WindowsSmartNative.SmartCommand,
            };

            var ptr = Marshal.AllocHGlobal(48);
            try
            {
                Marshal.StructureToPtr(apt, ptr, false);
                Assert.Equal(48, Marshal.ReadInt16(ptr, 0));
                Assert.Equal(WindowsSmartNative.AtaFlagsDataIn, Marshal.ReadInt16(ptr, 2));
                Assert.Equal(512, Marshal.ReadInt32(ptr, 8));
                Assert.Equal(48L, Marshal.ReadInt64(ptr, 24));
                Assert.Equal(WindowsSmartNative.SmartReadData, Marshal.ReadByte(ptr, 40));
                Assert.Equal(0x4F, Marshal.ReadByte(ptr, 43));
                Assert.Equal(0xC2, Marshal.ReadByte(ptr, 44));
                Assert.Equal(WindowsSmartNative.SmartCommand, Marshal.ReadByte(ptr, 46));
            }
            finally
            {
                Marshal.FreeHGlobal(ptr);
            }
        }
    }
}

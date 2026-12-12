using System.Runtime.InteropServices;
using System.Runtime.Versioning;

namespace VectorNNTPD.StorageService.Storage.Smart.Windows
{
    /// <summary>
    /// Windows native SMART transport via <c>IOCTL_ATA_PASS_THROUGH</c> and protocol-specific queries.
    /// </summary>
    /// <remarks>
    /// Many USB bridges and RAID controllers do not expose pass-through. Failures are classified
    /// rather than reported as healthy.
    /// </remarks>
    [SupportedOSPlatform("windows")]
    public sealed class WindowsSmartCommandTransport : ISmartCommandTransport
    {
        /// <inheritdoc />
        public Task<SmartTransportResponse> AtaSmartReadDataAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            Task.FromResult(AtaCommand(devicePath, WindowsSmartNative.SmartReadData, withData: true, timeout, cancellationToken));

        /// <inheritdoc />
        public Task<SmartTransportResponse> AtaSmartReadThresholdsAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            Task.FromResult(AtaCommand(devicePath, WindowsSmartNative.SmartReadThresholds, withData: true, timeout, cancellationToken));

        /// <inheritdoc />
        public Task<SmartAtaReturnStatusResponse> AtaSmartReturnStatusAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var (status, detail, payload, cylLow, cylHigh) = AtaCommandCore(
                devicePath,
                WindowsSmartNative.SmartReturnStatus,
                withData: false,
                timeout);
            if (status == SmartCollectionStatus.Succeeded)
            {
                return Task.FromResult(new SmartAtaReturnStatusResponse(status, cylLow, cylHigh, detail));
            }

            return Task.FromResult(new SmartAtaReturnStatusResponse(status, 0, 0, detail));
        }

        /// <inheritdoc />
        public Task<SmartTransportResponse> NvmeSmartHealthLogAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            // Full STORAGE_PROTOCOL_SPECIFIC_DATA plumbing varies by Windows build/driver.
            // Report pass-through limitation explicitly when not available rather than inventing data.
            _ = devicePath;
            _ = timeout;
            return Task.FromResult(new SmartTransportResponse(
                SmartCollectionStatus.PassThroughUnsupported,
                [],
                "Windows NVMe SMART protocol-specific query not available on this driver/path; classified as PassThroughUnsupported."));
        }

        /// <summary>Issues an ATA SMART command and returns the data buffer response.</summary>
        /// <param name="devicePath">Physical drive path.</param>
        /// <param name="feature">SMART feature register.</param>
        /// <param name="withData"><see langword="true"/> when a 512-byte data-in buffer is expected.</param>
        /// <param name="timeout">Command timeout.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Transport response.</returns>
        private static SmartTransportResponse AtaCommand(
            string devicePath,
            byte feature,
            bool withData,
            TimeSpan timeout,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var (status, detail, payload, _, _) = AtaCommandCore(devicePath, feature, withData, timeout);
            return new SmartTransportResponse(status, payload, detail);
        }

        /// <summary>Core ATA_PASS_THROUGH execution returning payload and cylinder registers.</summary>
        /// <param name="devicePath">Physical drive path.</param>
        /// <param name="feature">SMART feature register.</param>
        /// <param name="withData"><see langword="true"/> when a 512-byte data-in buffer is expected.</param>
        /// <param name="timeout">Command timeout.</param>
        /// <returns>Status, detail, payload, and cylinder registers.</returns>
        private static (SmartCollectionStatus Status, string? Detail, byte[] Payload, byte CylLow, byte CylHigh) AtaCommandCore(
            string devicePath,
            byte feature,
            bool withData,
            TimeSpan timeout)
        {
            // IOCTL_ATA_PASS_THROUGH requires FILE_READ_ACCESS|FILE_WRITE_ACCESS on the handle.
            // Read-only CreateFile yields ERROR_ACCESS_DENIED (5) even for SMART READ DATA.
            var handle = WindowsSmartNative.CreateFile(
                devicePath,
                WindowsSmartNative.GenericReadWrite,
                WindowsSmartNative.FileShareRead | WindowsSmartNative.FileShareWrite,
                IntPtr.Zero,
                WindowsSmartNative.OpenExisting,
                WindowsSmartNative.FileAttributeNormal,
                IntPtr.Zero);
            if (handle == WindowsSmartNative.InvalidHandleValue)
            {
                return (ClassifyCreateError(), "CreateFile failed: " + Marshal.GetLastPInvokeError(), [], 0, 0);
            }

            try
            {
                var dataLen = withData ? AtaSmartParser.SmartPageLength : 0;
                var headerSize = Marshal.SizeOf<WindowsSmartNative.AtaPassThroughEx>();
                var total = headerSize + dataLen;
                var buffer = Marshal.AllocHGlobal(total);
                try
                {
                    for (var i = 0; i < total; i++)
                    {
                        Marshal.WriteByte(buffer, i, 0);
                    }

                    var apt = new WindowsSmartNative.AtaPassThroughEx
                    {
                        Length = (ushort)headerSize,
                        AtaFlags = withData ? WindowsSmartNative.AtaFlagsDataIn : (byte)0,
                        DataTransferLength = (uint)dataLen,
                        TimeOutValue = (uint)Math.Max(1, timeout.TotalSeconds),
                        DataBufferOffset = withData ? (ulong)headerSize : 0UL,
                    };
                    // Task file: Features, SectorCount, LbaLow, LbaMid, LbaHigh, Device, Command, Reserved
                    // After completion Windows returns Error/Status in Curr0/Curr6; LBA Mid/High hold SMART cylinders.
                    apt.Curr0 = feature;
                    apt.Curr1 = withData ? (byte)1 : (byte)0;
                    apt.Curr3 = 0x4F;
                    apt.Curr4 = 0xC2;
                    apt.Curr6 = WindowsSmartNative.SmartCommand;

                    Marshal.StructureToPtr(apt, buffer, false);
                    if (withData)
                    {
                        // smartmontools paints 0xCF so an untouched driver buffer is detectable.
                        Marshal.WriteByte(
                            IntPtr.Add(buffer, headerSize),
                            WindowsAtaPassThroughValidation.DataInMagic);
                    }

                    var ok = WindowsSmartNative.DeviceIoControl(
                        handle,
                        WindowsSmartNative.IoctlAtaPassThrough,
                        buffer,
                        (uint)total,
                        buffer,
                        (uint)total,
                        out var bytesReturned,
                        IntPtr.Zero);
                    if (!ok)
                    {
                        return (ClassifyIoctlError(), "DeviceIoControl ATA_PASS_THROUGH failed: " + Marshal.GetLastPInvokeError(), [], 0, 0);
                    }

                    var result = Marshal.PtrToStructure<WindowsSmartNative.AtaPassThroughEx>(buffer);
                    // DeviceIoControl success is not sufficient: reject ATA ERR and unexpected DRQ.
                    if (!WindowsAtaPassThroughValidation.TryAcceptAtaStatus(
                            result.Curr6,
                            result.Curr0,
                            out var rejectedStatus,
                            out var rejectedDetail))
                    {
                        return (rejectedStatus, rejectedDetail, [], result.Curr3, result.Curr4);
                    }

                    var cylLow = result.Curr3;
                    var cylHigh = result.Curr4;
                    byte[] payload = [];
                    if (withData)
                    {
                        payload = new byte[dataLen];
                        Marshal.Copy(IntPtr.Add(buffer, headerSize), payload, 0, dataLen);
                        if (!WindowsAtaPassThroughValidation.TryAcceptDataInBuffer(
                                bytesReturned,
                                total,
                                payload,
                                out var dataDetail))
                        {
                            // Distinct from RETURN STATUS: data-in provenance failed; do not invent SMART.
                            return (SmartCollectionStatus.MalformedResponse, dataDetail, [], cylLow, cylHigh);
                        }
                    }

                    return (SmartCollectionStatus.Succeeded, null, payload, cylLow, cylHigh);
                }
                finally
                {
                    Marshal.FreeHGlobal(buffer);
                }
            }
            finally
            {
                _ = WindowsSmartNative.CloseHandle(handle);
            }
        }

        /// <summary>Classifies Win32 error after CreateFile failure.</summary>
        /// <returns>Collection status.</returns>
        private static SmartCollectionStatus ClassifyCreateError()
        {
            var err = Marshal.GetLastPInvokeError();
            return err switch
            {
                2 => SmartCollectionStatus.DeviceNotPresent,
                5 => SmartCollectionStatus.PermissionDenied,
                32 => SmartCollectionStatus.DeviceBusy,
                _ => SmartCollectionStatus.Failed,
            };
        }

        /// <summary>Classifies Win32 error after DeviceIoControl failure.</summary>
        /// <returns>Collection status.</returns>
        private static SmartCollectionStatus ClassifyIoctlError()
        {
            var err = Marshal.GetLastPInvokeError();
            return err switch
            {
                1 => SmartCollectionStatus.PassThroughUnsupported,
                5 => SmartCollectionStatus.PermissionDenied,
                50 => SmartCollectionStatus.UnsupportedCommand,
                87 => SmartCollectionStatus.PassThroughUnsupported,
                121 => SmartCollectionStatus.Timeout,
                _ => SmartCollectionStatus.TransportError,
            };
        }
    }
}

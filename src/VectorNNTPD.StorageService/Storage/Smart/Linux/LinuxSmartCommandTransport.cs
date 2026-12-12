using System.Runtime.InteropServices;
using System.Runtime.Versioning;

namespace VectorNNTPD.StorageService.Storage.Smart.Linux
{
    /// <summary>
    /// Linux native SMART transport via SG_IO ATA PASS-THROUGH and NVMe admin ioctl.
    /// </summary>
    [SupportedOSPlatform("linux")]
    public sealed class LinuxSmartCommandTransport : ISmartCommandTransport
    {
        /// <inheritdoc />
        public Task<SmartTransportResponse> AtaSmartReadDataAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            Task.FromResult(AtaSmartBufferCommand(devicePath, LinuxSmartNative.SmartReadData, timeout, cancellationToken));

        /// <inheritdoc />
        public Task<SmartTransportResponse> AtaSmartReadThresholdsAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            Task.FromResult(AtaSmartBufferCommand(devicePath, LinuxSmartNative.SmartReadThresholds, timeout, cancellationToken));

        /// <inheritdoc />
        public Task<SmartAtaReturnStatusResponse> AtaSmartReturnStatusAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var (status, detail, cylLow, cylHigh) = AtaReturnStatus(devicePath, timeout);
            return Task.FromResult(new SmartAtaReturnStatusResponse(status, cylLow, cylHigh, detail));
        }

        /// <inheritdoc />
        public Task<SmartTransportResponse> NvmeSmartHealthLogAsync(
            string devicePath,
            TimeSpan timeout,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(NvmeGetSmartLog(devicePath, timeout));
        }

        /// <summary>Issues an ATA SMART buffer command via SG_IO and returns the payload.</summary>
        /// <param name="devicePath">Block device path.</param>
        /// <param name="smartFeature">SMART feature register (READ DATA / thresholds).</param>
        /// <param name="timeout">Command timeout.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>Transport response with a 512-byte page on success.</returns>
        private static SmartTransportResponse AtaSmartBufferCommand(
            string devicePath,
            byte smartFeature,
            TimeSpan timeout,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var buffer = new byte[AtaSmartParser.SmartPageLength];
            var (status, detail) = ExecuteAtaPassThrough(
                devicePath,
                smartFeature,
                buffer,
                dxferFromDev: true,
                timeout);
            return new SmartTransportResponse(status, status == SmartCollectionStatus.Succeeded ? buffer : [], detail);
        }

        /// <summary>Issues ATA SMART RETURN STATUS and returns cylinder registers.</summary>
        /// <param name="devicePath">Block device path.</param>
        /// <param name="timeout">Command timeout.</param>
        /// <returns>Status, detail, and cylinder low/high registers.</returns>
        private static (SmartCollectionStatus Status, string? Detail, byte CylLow, byte CylHigh) AtaReturnStatus(
            string devicePath,
            TimeSpan timeout)
        {
            var (status, detail) = ExecuteAtaPassThrough(
                devicePath,
                LinuxSmartNative.SmartReturnStatus,
                buffer: null,
                dxferFromDev: false,
                timeout,
                out var cylLow,
                out var cylHigh);
            return (status, detail, cylLow, cylHigh);
        }

        /// <summary>Executes SAT ATA PASS-THROUGH (16) via SG_IO (cylinder registers discarded).</summary>
        /// <param name="devicePath">Block device path.</param>
        /// <param name="smartFeature">SMART feature register.</param>
        /// <param name="buffer">Optional data-in buffer (512 bytes for READ DATA/thresholds).</param>
        /// <param name="dxferFromDev"><see langword="true"/> for PIO data-in.</param>
        /// <param name="timeout">Command timeout.</param>
        /// <returns>Status and non-secret detail.</returns>
        private static (SmartCollectionStatus Status, string? Detail) ExecuteAtaPassThrough(
            string devicePath,
            byte smartFeature,
            byte[]? buffer,
            bool dxferFromDev,
            TimeSpan timeout) =>
            ExecuteAtaPassThrough(devicePath, smartFeature, buffer, dxferFromDev, timeout, out _, out _);

        /// <summary>Executes SAT ATA PASS-THROUGH (16) via SG_IO.</summary>
        /// <param name="devicePath">Block device path.</param>
        /// <param name="smartFeature">SMART feature register.</param>
        /// <param name="buffer">Optional data-in buffer (512 bytes for READ DATA/thresholds).</param>
        /// <param name="dxferFromDev"><see langword="true"/> for PIO data-in.</param>
        /// <param name="timeout">Command timeout.</param>
        /// <param name="cylinderLow">Returned cylinder-low register.</param>
        /// <param name="cylinderHigh">Returned cylinder-high register.</param>
        /// <returns>Status and non-secret detail.</returns>
        private static (SmartCollectionStatus Status, string? Detail) ExecuteAtaPassThrough(
            string devicePath,
            byte smartFeature,
            byte[]? buffer,
            bool dxferFromDev,
            TimeSpan timeout,
            out byte cylinderLow,
            out byte cylinderHigh)
        {
            cylinderLow = 0;
            cylinderHigh = 0;
            var fd = LinuxSmartNative.open(devicePath, LinuxSmartNative.ORdonly);
            if (fd < 0)
            {
                return ClassifyOpenError();
            }

            // SAT ATA PASS-THROUGH (16): PROTOCOL in CDB byte1 bits 4:1; T_DIR / CK_COND in byte2.
            var protocol = dxferFromDev
                ? LinuxSmartNative.AtaProtocolPioDataIn
                : LinuxSmartNative.AtaProtocolNonData;
            var cdb = new byte[16];
            cdb[0] = LinuxSmartNative.AtaPassThrough16;
            cdb[1] = (byte)(protocol << 1); // extend=0
            // Byte2: data-in → T_DIR|BYTE_BLOCK|T_LENGTH=sector_count; non-data → CK_COND for ATA status in sense.
            cdb[2] = dxferFromDev ? (byte)0x0E : (byte)0x20;
            cdb[4] = smartFeature; // features
            cdb[6] = dxferFromDev ? (byte)0x01 : (byte)0x00; // one SMART sector when transferring
            cdb[8] = LinuxSmartNative.SmartFeatureCylinderLow;
            cdb[10] = LinuxSmartNative.SmartFeatureCylinderHigh;
            cdb[14] = LinuxSmartNative.SmartCommand;

            var sense = new byte[LinuxSmartNative.SenseBufferLength];
            var handleCdb = GCHandle.Alloc(cdb, GCHandleType.Pinned);
            var handleSense = GCHandle.Alloc(sense, GCHandleType.Pinned);
            GCHandle handleBuf = default;
            try
            {
                var hdr = new LinuxSmartNative.SgIoHdr
                {
                    InterfaceId = 'S' << 8,
                    DxferDirection = dxferFromDev
                        ? (int)LinuxSmartNative.SgDxferFromDev
                        : (int)LinuxSmartNative.SgDxferNone,
                    CmdLen = 16,
                    MxSbLen = (byte)sense.Length,
                    DxferLen = buffer is null ? 0u : (uint)buffer.Length,
                    Cmdp = handleCdb.AddrOfPinnedObject(),
                    Sbp = handleSense.AddrOfPinnedObject(),
                    Timeout = (uint)Math.Max(1, timeout.TotalMilliseconds),
                };

                if (buffer is not null)
                {
                    handleBuf = GCHandle.Alloc(buffer, GCHandleType.Pinned);
                    hdr.Dxferp = handleBuf.AddrOfPinnedObject();
                }

                var rc = LinuxSmartNative.ioctl(fd, (UIntPtr)LinuxSmartNative.SgIo, ref hdr);
                if (rc < 0)
                {
                    return ClassifyIoctlError();
                }

                if (hdr.HostStatus != 0 || hdr.DriverStatus != 0)
                {
                    return (SmartCollectionStatus.TransportError,
                        $"SG_IO host=0x{hdr.HostStatus:X} driver=0x{hdr.DriverStatus:X} scsi=0x{hdr.Status:X}");
                }

                // CK_COND: extract ATA cylinder registers from descriptor sense when present.
                // Without a parseable ATA return descriptor, RETURN STATUS is inconclusive (not "passed").
                // Bound parsing to the driver-returned sense length; do not assume the full 64-byte buffer.
                if (smartFeature == LinuxSmartNative.SmartReturnStatus)
                {
                    var senseLen = Math.Min((int)hdr.SbLenWr, sense.Length);
                    if (!AtaSmartParser.TryExtractAtaCylindersFromSense(
                            sense.AsSpan(0, senseLen),
                            out cylinderLow,
                            out cylinderHigh))
                    {
                        return (SmartCollectionStatus.MalformedResponse,
                            "SMART RETURN STATUS sense lacked ATA cylinder registers.");
                    }

                    return (SmartCollectionStatus.Succeeded, null);
                }

                cylinderLow = LinuxSmartNative.SmartFeatureCylinderLow;
                cylinderHigh = LinuxSmartNative.SmartFeatureCylinderHigh;
                return (SmartCollectionStatus.Succeeded, null);
            }
            finally
            {
                if (handleBuf.IsAllocated)
                {
                    handleBuf.Free();
                }

                handleCdb.Free();
                handleSense.Free();
                _ = LinuxSmartNative.close(fd);
            }
        }

        /// <summary>Reads the NVMe SMART/Health Information Log via admin ioctl.</summary>
        /// <param name="devicePath">NVMe device path.</param>
        /// <param name="timeout">Command timeout.</param>
        /// <returns>Transport response with log bytes or classified failure.</returns>
        private static SmartTransportResponse NvmeGetSmartLog(string devicePath, TimeSpan timeout)
        {
            var fd = LinuxSmartNative.open(devicePath, LinuxSmartNative.ORdonly);
            if (fd < 0)
            {
                var (status, detail) = ClassifyOpenError();
                return new SmartTransportResponse(status, [], detail);
            }

            var buffer = new byte[NvmeSmartParser.LogPageLength];
            var handle = GCHandle.Alloc(buffer, GCHandleType.Pinned);
            try
            {
                // NUMDL = 127 (128 dwords = 512 bytes), LID = 0x02
                var cmd = new LinuxSmartNative.NvmeAdminCmd
                {
                    Opcode = LinuxSmartNative.NvmeAdminGetLogPage,
                    NsId = 0xFFFFFFFF,
                    Addr = (ulong)handle.AddrOfPinnedObject(),
                    DataLen = (uint)buffer.Length,
                    Cdw10 = (127u) | (LinuxSmartNative.NvmeSmartLogLid << 16),
                    TimeoutMs = (uint)Math.Max(1, timeout.TotalMilliseconds),
                };

                // _IOWR('N', 0x41, sizeof(nvme_admin_cmd)) — size taken from marshaled layout (x64/ARM64).
                var rc = LinuxSmartNative.ioctl(fd, LinuxSmartNative.NvmeIoctlAdminCmd, ref cmd);
                if (rc < 0)
                {
                    var (status, detail) = ClassifyIoctlError();
                    return new SmartTransportResponse(status, [], detail);
                }

                return new SmartTransportResponse(SmartCollectionStatus.Succeeded, buffer, null);
            }
            finally
            {
                handle.Free();
                _ = LinuxSmartNative.close(fd);
            }
        }

        /// <summary>Classifies errno after a failed open.</summary>
        /// <returns>Status and detail.</returns>
        private static (SmartCollectionStatus, string?) ClassifyOpenError()
        {
            var err = Marshal.GetLastPInvokeError();
            return err switch
            {
                2 => (SmartCollectionStatus.DeviceNotPresent, "ENOENT"),
                13 => (SmartCollectionStatus.PermissionDenied, "EACCES"),
                19 => (SmartCollectionStatus.DeviceNotPresent, "ENODEV"),
                16 => (SmartCollectionStatus.DeviceBusy, "EBUSY"),
                _ => (SmartCollectionStatus.Failed, "open errno=" + err),
            };
        }

        /// <summary>Classifies errno after a failed ioctl.</summary>
        /// <returns>Status and detail.</returns>
        private static (SmartCollectionStatus, string?) ClassifyIoctlError()
        {
            var err = Marshal.GetLastPInvokeError();
            return err switch
            {
                1 => (SmartCollectionStatus.PermissionDenied, "EPERM"),
                13 => (SmartCollectionStatus.PermissionDenied, "EACCES"),
                25 => (SmartCollectionStatus.PassThroughUnsupported, "ENOTTY"),
                95 => (SmartCollectionStatus.UnsupportedCommand, "EOPNOTSUPP"),
                110 => (SmartCollectionStatus.Timeout, "ETIMEDOUT"),
                16 => (SmartCollectionStatus.DeviceBusy, "EBUSY"),
                _ => (SmartCollectionStatus.TransportError, "ioctl errno=" + err),
            };
        }
    }
}
